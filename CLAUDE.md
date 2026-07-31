# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A minimal Apache Spark on Kubernetes setup: PySpark jobs are packaged into a Docker image and submitted to a local Kubernetes cluster (minikube or kind) via Spark's native Kubernetes scheduler (no Spark Operator, no external schedulers). A Flask dashboard and Spark History Server provide web UIs for monitoring and job submission.

There is no test suite, linter, or build system beyond Docker builds — this is an infra/scripts project, not an application with a CI pipeline.

## Common commands

```bash
# One-time cluster setup: starts minikube/kind, builds the spark-jobs image, applies namespace + RBAC
./scripts/setup-cluster.sh

# Submit a job (rebuilds the image first, then streams driver logs)
./scripts/submit-job.sh simple_counter
./scripts/submit-job.sh word_count
./scripts/submit-job.sh my_job          # any file in jobs/<name>.py

# Deploy the dashboard (port 5000) and history server (port 18080), with optional auto port-forward
./scripts/setup-ui.sh

# Tear down jobs/pods, optionally the namespace, optionally the cluster itself
./scripts/cleanup.sh

# Direct kubectl inspection
kubectl get pods -n spark -w
kubectl logs -n spark -l spark-role=driver -f
kubectl logs -n spark -l spark-role=executor -f
kubectl delete jobs --all -n spark
```

There are no unit tests. To validate a change, run the relevant script against a real (local) cluster and check pod/job status and logs as above.

## Architecture

**Job execution flow**: `submit-job.sh` builds `spark-jobs:latest` from the root `Dockerfile` (which just bakes `jobs/*.py` into an `apache/spark` base image), loads it into kind if applicable, then creates a Kubernetes `Job` whose container runs `spark-submit --master k8s://... --deploy-mode cluster`. Spark's own Kubernetes scheduler (not this repo's code) then creates the driver pod, which in turn creates executor pods directly via the K8s API — this is Spark's native K8s integration.

**Two ways jobs get submitted**, and they differ in deploy mode:
- CLI path (`scripts/submit-job.sh`): jobs baked into the Docker image at build time, submitted with `--deploy-mode cluster` (driver runs as its own pod inside the K8s Job).
- Dashboard path (`dashboard/app.py`, `/api/upload` + `/api/run-uploaded/<job_id>`): job source is uploaded as a ConfigMap (not baked into an image), and submitted with `--deploy-mode client` — the K8s Job container *is* the driver, and a headless Service (`clusterIP: None`) is created alongside it so executors can reach the driver back for block-manager/RPC communication. This distinction (`cluster` vs `client` deploy mode, image-baked vs ConfigMap-mounted code) is the main thing to get right when touching job submission logic.

**RBAC is split into two service accounts**, matching the two writers to the cluster:
- `spark` (k8s/rbac.yaml): used by driver pods to create/manage executor pods, services, configmaps, and PVCs — this is what Spark itself needs at runtime.
- `spark-dashboard` (k8s/dashboard.yaml): used by the Flask dashboard to list pods/jobs, stream logs, and create/delete Jobs, Services, and ConfigMaps on behalf of users.

**Event log persistence**: both the CLI and dashboard submission paths mount the same `spark-history-pvc` PersistentVolumeClaim at `/tmp/spark-events` (`spark.eventLog.enabled=true` / `spark.eventLog.dir=...`), and the History Server deployment (`k8s/spark-history-server.yaml`) reads from that same PVC/path. If you change the event log path or add a new submission path, keep the driver's `spark.eventLog.dir` conf and the History Server's `spark.history.fs.logDirectory` in sync.

**Dashboard** (`dashboard/app.py`, Flask + `kubernetes` Python client): talks to the K8s API directly (in-cluster config in the pod, falls back to local kubeconfig) rather than shelling out to `kubectl`. It infers a pod's "role" (driver/executor/history-server/dashboard/submitter) from labels/name for display purposes only — this is presentation logic, not something the scheduler relies on. `scripts/setup-ui.sh` builds the dashboard's Docker image from a *generated* temporary Dockerfile (not `dashboard/Dockerfile` directly — see `TEMP_DIR` handling) that copies `dashboard/` and `jobs/` together; check that generation logic if `dashboard/Dockerfile` and `setup-ui.sh` drift apart.

**Naming constraints**: Kubernetes object names must be lowercase alphanumeric+dashes, so job filenames using underscores (e.g. `simple_counter.py`) get their underscores translated to dashes for the K8s Job name (`tr '_' '-'` in `submit-job.sh`; `re.sub` sanitization in the dashboard's upload handler). Keep this in mind when adding new jobs or changing naming logic.

**Local-cluster assumptions baked into the scripts**: `imagePullPolicy: Never` everywhere (images must be built/loaded into the local cluster, never pulled from a registry), and NodePort services with fixed ports (30050 dashboard, 30080 history server) rather than Ingress/LoadBalancer. `setup-ui.sh` detects OrbStack/minikube/kind to print the right access URL but always falls back to port-forwarding instructions.

## Adding a new Spark job

1. Add `jobs/<name>.py` with a `main()` guarded by `if __name__ == "__main__":`, using `SparkSession.builder.appName(...).getOrCreate()` (see `jobs/simple_counter.py` / `jobs/word_count.py` for the expected shape/logging style).
2. Run `./scripts/submit-job.sh <name>` — it rebuilds the image automatically, so no separate build step is needed.
