# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A minimal Apache Spark on Kubernetes setup: PySpark jobs are packaged into a Docker image and submitted to a local Kubernetes cluster (minikube or kind). Two submission paths coexist: Spark's native Kubernetes scheduler (`spark-submit` invoked directly, no operator) and, optionally, the Kubeflow Spark Operator (`SparkApplication` CRD). A Flask dashboard and Spark History Server provide web UIs for monitoring and job submission — the dashboard currently only drives the native path.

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

# Optional: install the Kubeflow Spark Operator (kubectl apply of vendored manifests,
# namespace spark-operator, watches namespace spark) - no Helm needed at install time
./scripts/setup-operator.sh

# Submit a job via the Spark Operator (SparkApplication CRD) instead of spark-submit directly
./scripts/submit-job-operator.sh simple_counter
./scripts/submit-job-operator.sh word_count

# Tear down jobs/pods (both submission paths), optionally the namespace, optionally the cluster itself
./scripts/cleanup.sh

# Direct kubectl inspection
kubectl get pods -n spark -w
kubectl logs -n spark -l spark-role=driver -f
kubectl logs -n spark -l spark-role=executor -f
kubectl delete jobs --all -n spark
kubectl get sparkapplication -n spark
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

**Event log persistence**: the CLI, dashboard, and operator submission paths all mount the same `spark-history-pvc` PersistentVolumeClaim at `/tmp/spark-events` (`spark.eventLog.enabled=true` / `spark.eventLog.dir=...`), and the History Server deployment (`k8s/spark-history-server.yaml`) reads from that same PVC/path. If you change the event log path or add a new submission path, keep the driver's `spark.eventLog.dir` conf and the History Server's `spark.history.fs.logDirectory` in sync. This PVC only exists once `k8s/spark-history-server.yaml` has been applied (normally via `./scripts/setup-ui.sh`) — submitting a job before that leaves the driver pod stuck in `Pending` forever (`FailedScheduling: persistentvolumeclaim "spark-history-pvc" not found`), since none of the submission paths create it themselves. `submit-job-operator.sh` checks for it up front and fails fast with a clear message instead of leaving you to debug a silently-stuck pod; the native `submit-job.sh` path has no such check and will hang the same way.

**Spark Operator path** (`scripts/setup-operator.sh`, `scripts/submit-job-operator.sh`, `jobs/operator/*.yaml`): a third, declarative way to submit jobs, using the community **Kubeflow Spark Operator** (`sparkoperator.k8s.io/v1beta2` `SparkApplication` CRD) — not the official Apache Spark Kubernetes Operator, which requires Spark 4.0+ and is incompatible with this repo's Spark 3.5.3. Key points:
- Installed via plain `kubectl apply -f`, not Helm — `k8s/spark-operator-crds.yaml` and `k8s/spark-operator.yaml` are static manifests **vendored** from the `kubeflow/spark-operator` Helm chart (rendered once with `helm template`, not maintained by hand). Each file's header comment documents the exact chart version and command to regenerate it if it ever needs to be updated/upgraded. `k8s/spark-operator-values.yaml` records the values used for that render (kept for provenance/regeneration, not read at install time).
- `scripts/setup-operator.sh` applies the CRDs with `kubectl apply --server-side --force-conflicts`, not plain `kubectl apply`: their OpenAPI schemas are large enough that client-side apply fails (`metadata.annotations: Too long`, >262144 bytes) trying to stuff the whole object into the `kubectl.kubernetes.io/last-applied-configuration` annotation. Keep `--server-side` if you ever touch that command.
- The operator's control plane runs in its own `spark-operator` namespace but is scoped to only watch/manage `SparkApplication` objects in the `spark` namespace (baked into the vendored manifest at render time via `spark.jobNamespaces`).
- It deliberately reuses the existing `spark` ServiceAccount/Role (`k8s/rbac.yaml`) for driver pods via `spec.driver.serviceAccount: spark` in each `SparkApplication` manifest — the chart's own per-job-namespace ServiceAccount/Role (`spark-operator-spark`) was stripped out of the vendored manifest for this reason, since the existing Role's permissions (pods, pods/log, services, configmaps, PVCs) already cover what a driver needs. Don't confuse this with the *operator's own* controller/webhook Role bindings into the `spark` namespace (still present in `k8s/spark-operator.yaml`) — those are what let the operator's control-plane pods manage `SparkApplication`-owned resources there, a separate concern from the driver's own permissions.
- `jobs/operator/spark-app-<name>.yaml` files are the declarative equivalent of what `submit-job.sh` builds inline via heredoc; `submit-job-operator.sh` maps a job argument to its manifest the same way (`tr '_' '-'`, e.g. `simple_counter` → `jobs/operator/spark-app-simple-counter.yaml` → `SparkApplication` named `simple-counter`). Adding a job to this path means adding both the `.py` file *and* a matching manifest.
- The operator still runs Spark's native K8s backend under the hood, so driver pods get the same `spark-role=driver` label as the non-operator path, plus `spark-app-name=<SparkApplication name>` — used by `submit-job-operator.sh` to find the right driver pod.
- The dashboard does not use this path (out of scope for now) — it still creates `batch/v1` Jobs directly.
- `jobs/spark-job-counter.yaml` / `jobs/spark-job-wordcount.yaml` are pre-existing, unreferenced example manifests (not wired into any script) — do not confuse them with the active `jobs/operator/*.yaml` manifests.

**Dashboard** (`dashboard/app.py`, Flask + `kubernetes` Python client): talks to the K8s API directly (in-cluster config in the pod, falls back to local kubeconfig) rather than shelling out to `kubectl`. It infers a pod's "role" (driver/executor/history-server/dashboard/submitter) from labels/name for display purposes only — this is presentation logic, not something the scheduler relies on. `scripts/setup-ui.sh` builds the dashboard's Docker image from a *generated* temporary Dockerfile (not `dashboard/Dockerfile` directly — see `TEMP_DIR` handling) that copies `dashboard/` and `jobs/` together; check that generation logic if `dashboard/Dockerfile` and `setup-ui.sh` drift apart.

**Naming constraints**: Kubernetes object names must be lowercase alphanumeric+dashes, so job filenames using underscores (e.g. `simple_counter.py`) get their underscores translated to dashes for the K8s Job name (`tr '_' '-'` in `submit-job.sh`; `re.sub` sanitization in the dashboard's upload handler). Keep this in mind when adding new jobs or changing naming logic.

**Local-cluster assumptions baked into the scripts**: `imagePullPolicy: Never` everywhere (images must be built/loaded into the local cluster, never pulled from a registry), and NodePort services with fixed ports (30050 dashboard, 30080 history server) rather than Ingress/LoadBalancer. `setup-ui.sh` detects OrbStack/minikube/kind to print the right access URL but always falls back to port-forwarding instructions.

## Adding a new Spark job

1. Add `jobs/<name>.py` with a `main()` guarded by `if __name__ == "__main__":`, using `SparkSession.builder.appName(...).getOrCreate()` (see `jobs/simple_counter.py` / `jobs/word_count.py` for the expected shape/logging style).
2. Run `./scripts/submit-job.sh <name>` — it rebuilds the image automatically, so no separate build step is needed.
3. To also make it runnable via the Spark Operator, add `jobs/operator/spark-app-<name-with-dashes>.yaml` (copy an existing one in that directory and adjust `metadata.name` and `mainApplicationFile`), then run `./scripts/submit-job-operator.sh <name>`.
