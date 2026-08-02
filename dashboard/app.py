import os
import json
import re
from datetime import datetime
from flask import Flask, render_template, jsonify, request, Response
from kubernetes import client, config
from kubernetes.client.rest import ApiException

app = Flask(__name__)

# Load Kubernetes config
try:
    config.load_incluster_config()
except:
    config.load_kube_config()

v1 = client.CoreV1Api()
batch_v1 = client.BatchV1Api()

NAMESPACE = os.environ.get("SPARK_NAMESPACE", "spark")


def get_pods():
    """Get all pods in the spark namespace"""
    try:
        pods = v1.list_namespaced_pod(namespace=NAMESPACE)
        result = []
        for pod in pods.items:
            role = "unknown"
            if pod.metadata.labels:
                if pod.metadata.labels.get("spark-role") == "driver":
                    role = "driver"
                elif pod.metadata.labels.get("spark-role") == "executor":
                    role = "executor"
                elif "spark-history" in pod.metadata.name:
                    role = "history-server"
                elif "dashboard" in pod.metadata.name:
                    role = "dashboard"
                else:
                    role = "submitter"

            result.append({
                "name": pod.metadata.name,
                "status": pod.status.phase,
                "role": role,
                "created": pod.metadata.creation_timestamp.isoformat() if pod.metadata.creation_timestamp else None,
                "ip": pod.status.pod_ip,
                "node": pod.spec.node_name,
            })
        return sorted(result, key=lambda x: x["created"] or "", reverse=True)
    except ApiException:
        return []


def get_jobs():
    """Get all jobs in the spark namespace"""
    try:
        jobs = batch_v1.list_namespaced_job(namespace=NAMESPACE)
        result = []
        for job in jobs.items:
            status = "unknown"
            if job.status.succeeded:
                status = "completed"
            elif job.status.failed:
                status = "failed"
            elif job.status.active:
                status = "running"
            else:
                status = "pending"

            result.append({
                "name": job.metadata.name,
                "status": status,
                "created": job.metadata.creation_timestamp.isoformat() if job.metadata.creation_timestamp else None,
                "completions": f"{job.status.succeeded or 0}/{job.spec.completions or 1}",
                "duration": str(job.status.completion_time - job.status.start_time) if job.status.completion_time and job.status.start_time else "running",
            })
        return sorted(result, key=lambda x: x["created"] or "", reverse=True)
    except ApiException:
        return []


def get_uploaded_jobs():
    """Get list of uploaded job ConfigMaps"""
    try:
        configmaps = v1.list_namespaced_config_map(
            namespace=NAMESPACE,
            label_selector="spark-job-type=uploaded"
        )
        return [cm.metadata.name.replace("spark-job-", "") for cm in configmaps.items]
    except ApiException:
        return []


def get_pod_logs(pod_name, lines=100):
    """Get logs from a pod"""
    try:
        logs = v1.read_namespaced_pod_log(
            name=pod_name,
            namespace=NAMESPACE,
            tail_lines=lines
        )
        return logs
    except ApiException as e:
        return f"Error getting logs: {e.reason}"


@app.route("/")
def index():
    """Main dashboard page"""
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    """Get cluster status"""
    pods = get_pods()
    jobs = get_jobs()

    pod_counts = {"Running": 0, "Completed": 0, "Pending": 0, "Failed": 0}
    for pod in pods:
        status = pod["status"]
        if status in pod_counts:
            pod_counts[status] += 1
        elif status == "Succeeded":
            pod_counts["Completed"] += 1

    return jsonify({
        "pods": pods,
        "jobs": jobs,
        "pod_counts": pod_counts,
        "uploaded_jobs": get_uploaded_jobs(),
        "timestamp": datetime.now().isoformat()
    })


@app.route("/api/logs/<pod_name>")
def api_logs(pod_name):
    """Get pod logs"""
    lines = request.args.get("lines", 200, type=int)
    logs = get_pod_logs(pod_name, lines)
    return jsonify({"pod": pod_name, "logs": logs})


@app.route("/api/upload", methods=["POST"])
def api_upload():
    """Upload a new Spark job file"""
    if "file" not in request.files:
        return jsonify({"error": "No file provided"}), 400

    file = request.files["file"]
    if file.filename == "":
        return jsonify({"error": "No file selected"}), 400

    if not file.filename.endswith(".py"):
        return jsonify({"error": "Only .py files are allowed"}), 400

    content = file.read().decode("utf-8")

    # Generate safe job name from filename
    base_name = os.path.splitext(file.filename)[0]
    safe_name = re.sub(r"[^a-z0-9-]", "-", base_name.lower())
    safe_name = re.sub(r"-+", "-", safe_name).strip("-")[:50]
    timestamp = int(datetime.now().timestamp())
    job_id = f"{safe_name}-{timestamp}"

    # Create ConfigMap with the job code
    configmap = client.V1ConfigMap(
        metadata=client.V1ObjectMeta(
            name=f"spark-job-{job_id}",
            namespace=NAMESPACE,
            labels={
                "spark-job-type": "uploaded",
                "spark-job-name": safe_name
            }
        ),
        data={"job.py": content}
    )

    try:
        v1.create_namespaced_config_map(namespace=NAMESPACE, body=configmap)
        return jsonify({
            "success": True,
            "job_id": job_id,
            "message": f"Job '{file.filename}' uploaded successfully"
        })
    except ApiException as e:
        return jsonify({"error": f"Failed to upload job: {e.reason}"}), 500


@app.route("/api/run-uploaded/<job_id>", methods=["POST"])
def api_run_uploaded(job_id):
    """Run an uploaded job using client mode with K8s executors"""
    configmap_name = f"spark-job-{job_id}"
    timestamp = int(datetime.now().timestamp())
    k8s_job_name = f"spark-{job_id[:40]}-{timestamp}"[:63]  # K8s name limit

    # Verify ConfigMap exists
    try:
        v1.read_namespaced_config_map(name=configmap_name, namespace=NAMESPACE)
    except ApiException:
        return jsonify({"error": f"Job '{job_id}' not found"}), 404

    # Create job using CLIENT mode - driver here, executors on K8s
    job_manifest = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": k8s_job_name,
            "namespace": NAMESPACE,
            "labels": {"spark-role": "driver", "app": "spark-job"}
        },
        "spec": {
            "backoffLimit": 1,
            "ttlSecondsAfterFinished": 3600,
            "template": {
                "metadata": {
                    "labels": {
                        "app": "spark-job",
                        "spark-role": "driver",
                        "spark-job": f"uploaded-{job_id[:30]}"
                    }
                },
                "spec": {
                    "serviceAccountName": "spark",
                    "restartPolicy": "Never",
                    "volumes": [
                        {"name": "job-code", "configMap": {"name": configmap_name}},
                        {"name": "spark-events", "persistentVolumeClaim": {"claimName": "spark-history-pvc"}}
                    ],
                    "containers": [{
                        "name": "spark-driver",
                        "image": "spark-jobs:latest",
                        "imagePullPolicy": "Never",
                        "command": ["/opt/spark/bin/spark-submit"],
                        "args": [
                            "--master", "k8s://https://kubernetes.default.svc:443",
                            "--deploy-mode", "client",
                            "--name", f"uploaded-{job_id[:20]}",
                            "--conf", "spark.kubernetes.container.image=spark-jobs:latest",
                            "--conf", "spark.kubernetes.container.image.pullPolicy=Never",
                            "--conf", "spark.kubernetes.namespace=spark",
                            "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
                            "--conf", "spark.executor.instances=2",
                            "--conf", "spark.executor.memory=512m",
                            "--conf", "spark.executor.cores=1",
                            "--conf", "spark.driver.memory=512m",
                            "--conf", "spark.driver.cores=1",
                            "--conf", f"spark.driver.host={k8s_job_name}",
                            "--conf", "spark.kubernetes.executor.deleteOnTermination=true",
                            "--conf", "spark.eventLog.enabled=true",
                            "--conf", "spark.eventLog.dir=/tmp/spark-events",
                            "/opt/spark/work-dir/job.py"
                        ],
                        "volumeMounts": [
                            {"name": "job-code", "mountPath": "/opt/spark/work-dir", "readOnly": True},
                            {"name": "spark-events", "mountPath": "/tmp/spark-events"}
                        ],
                        "resources": {
                            "requests": {"memory": "512Mi", "cpu": "500m"},
                            "limits": {"memory": "1Gi", "cpu": "1"}
                        },
                        "ports": [
                            {"containerPort": 4040, "name": "spark-ui"},
                            {"containerPort": 7078, "name": "driver-port"},
                            {"containerPort": 7079, "name": "block-manager"}
                        ]
                    }]
                }
            }
        }
    }

    # Headless service for executor communication
    service_manifest = {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": k8s_job_name, "namespace": NAMESPACE},
        "spec": {
            "clusterIP": "None",
            "selector": {"job-name": k8s_job_name},
            "ports": [
                {"name": "driver", "port": 7078, "targetPort": 7078},
                {"name": "blockmanager", "port": 7079, "targetPort": 7079}
            ]
        }
    }

    try:
        try:
            v1.create_namespaced_service(namespace=NAMESPACE, body=service_manifest)
        except ApiException as e:
            if e.status != 409:
                raise

        batch_v1.create_namespaced_job(namespace=NAMESPACE, body=job_manifest)
        return jsonify({
            "success": True,
            "job_name": k8s_job_name,
            "message": f"Job started with K8s executors"
        })
    except ApiException as e:
        return jsonify({"error": f"Failed to start job: {e.reason}"}), 500


@app.route("/api/delete/job/<job_name>", methods=["DELETE"])
def api_delete_job(job_name):
    """Delete a job and its service"""
    try:
        batch_v1.delete_namespaced_job(name=job_name, namespace=NAMESPACE, propagation_policy="Background")
        try:
            v1.delete_namespaced_service(name=job_name, namespace=NAMESPACE)
        except:
            pass
        return jsonify({"success": True, "message": f"Job {job_name} deleted"})
    except ApiException as e:
        return jsonify({"error": f"Failed to delete job: {e.reason}"}), 500


@app.route("/api/delete/uploaded/<job_id>", methods=["DELETE"])
def api_delete_uploaded(job_id):
    """Delete an uploaded job ConfigMap"""
    try:
        v1.delete_namespaced_config_map(name=f"spark-job-{job_id}", namespace=NAMESPACE)
        return jsonify({"success": True, "message": f"Uploaded job deleted"})
    except ApiException as e:
        return jsonify({"error": f"Failed to delete: {e.reason}"}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
