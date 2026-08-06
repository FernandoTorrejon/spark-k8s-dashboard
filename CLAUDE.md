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

# Deploy a persistent Spark Connect server (SparkConnect CRD) - not a Job, stays running
./scripts/setup-connect-server.sh

# Tear down jobs/pods (all submission paths), optionally the namespace, optionally the cluster itself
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

**Spark Connect** (`jobs/operator/spark-connect-server.yaml`, `scripts/setup-connect-server.sh`): a fourth submission path, layered on the same Spark Operator install, but fundamentally different from the other three — it deploys a persistent gRPC server (`sc://host:15002`) that clients connect to remotely, not a one-shot job. Key points:
- Uses a *different* CRD, `SparkConnect` (`sparkoperator.k8s.io/v1alpha1`), also vendored in `k8s/spark-operator-crds.yaml` alongside `SparkApplication`/`ScheduledSparkApplication` and already installed by `setup-operator.sh` — it was simply unused until this path was added. Unlike `SparkApplication`, its spec has no `mainClass`/`mainApplicationFile`/`restartPolicy`: the operator's controller knows how to start `org.apache.spark.sql.connect.service.SparkConnectServer` itself and keeps it running/reconciled, closer to a `Deployment` than a `Job`. Verified against a real deploy: the server pod is always named `spark-connect-server` (labels `spark-role=connect-server`, `sparkoperator.k8s.io/connect-name=spark-connect`) — not the `spark-role=driver` label `SparkApplication` pods get — and executor pods are named `spark-connect-exec-<n>`.
- The manifest's `spec.server.service` embeds a full `v1.Service` — the CRD creates its own `Service` (fixed name `spark-connect`) exposing two NodePorts: `30150` for the gRPC client port (`15002`) and `30151` for the Spark UI (`4040`, same UI as any Spark app, with a "Connect" tab for session/request detail). `setup-connect-server.sh` prints both the direct NodePort URLs and `kubectl port-forward` equivalents, following the same dual pattern `setup-ui.sh` uses.
- The base `spark-jobs:latest` image does not bundle the Spark Connect server jars (verified: none of the 252 jars in `apache/spark:3.5.3-python3` match "connect"); the manifest resolves them at pod startup via `spark.jars.packages=org.apache.spark:spark-connect_2.12:3.5.3`, which requires outbound internet access from the pod to Maven Central on first start. If that proves unreliable in a given environment, baking the jars into the image at build time is the fallback (not implemented).
- It reuses the same PVC (`spark-history-pvc`) and `ServiceAccount spark` as the other operator-managed workloads, mounted via `spec.server.template` (a raw pod-template field, Spark's standard pod-template-merge mechanism — the container must be named `spark-kubernetes-driver`, Spark's default expected name, for the merge to apply). Because it's long-running rather than one-shot, the Spark History Server shows it as an "incomplete application" (refreshed periodically from the `.inprogress` event log) while it's up, complementing rather than replacing the live UI on port `4040`.
- `setup-connect-server.sh` deliberately does not stream logs or block waiting for completion (unlike `submit-job.sh`/`submit-job-operator.sh`) — the server never finishes on its own, so the script just waits for the pod to reach `Running` and prints connection instructions, then exits.
- Client and server are fully decoupled processes talking gRPC: `df.show()`/`print()`/any client-side rendering happens in the *client's* own process (e.g. `connect_client_example.py`'s own stdout), never in `spark-connect-server`'s pod logs — the server only computes and streams data back, it never formats or prints results itself. `kubectl logs spark-connect-server` only shows internal execution machinery (`DAGScheduler`, `SparkConnectExecutionManager` periodic maintenance, etc.), which is expected, not a sign anything is broken.
- **Three non-obvious fixes baked into `jobs/operator/spark-connect-server.yaml`'s pod templates, all found by actually running it, none apply to the other submission paths since they never exercise this code path:**
  1. `imagePullPolicy: Never` must be set explicitly per-container in `server.template`/`executor.template` — `SparkConnectSpec` has no top-level `imagePullPolicy` field like `SparkApplication` does, and Kubernetes defaults untagged-policy `:latest`-tagged images to `Always`, so without it the pod tries (and fails) to pull `spark-jobs:latest` from a registry that doesn't exist (`ImagePullBackOff`).
  2. `spark.jars.ivy: /tmp/ivy2` in `sparkConf` — `$HOME` (`/home/spark`) doesn't exist in the `apache/spark` base image and the non-root `spark` user can't create it (`/home` is root-owned), so Ivy's default cache path (`$HOME/.ivy2`) fails with `FileNotFoundException` when resolving `spark.jars.packages`.
  3. `workingDir: /tmp` on both the driver and executor containers in their templates — the image's `WORKDIR` (`/opt/spark/jobs`) is root-owned, mode `755`; when `spark.jars.packages` is set, Spark fetches a small sentinel jar (`org.spark-project.spark_unused`) into the process's current working directory at startup, which fails with `AccessDeniedException` for the non-root `spark` user unless redirected to a writable dir. This one is easy to miss because it only breaks *executors* (`CoarseGrainedExecutorBackend: Executor self-exiting`), not the driver — the driver's own crash-loop symptom is misleading (`ERROR TaskSchedulerImpl: Lost executor ... Unable to create executor due to ./org.spark-project.spark_unused-1.0.0.jar`, eventually `Max number of executor failures reached`); the real stack trace only shows up in the executor pod's own logs, which are easy to miss since failed executors get replaced/deleted within ~1s (use `kubectl get events -n spark` to find their names after the fact, or race a `kubectl logs` in the background against a `kubectl get pods -w` stream).

**Dashboard** (`dashboard/app.py`, Flask + `kubernetes` Python client): talks to the K8s API directly (in-cluster config in the pod, falls back to local kubeconfig) rather than shelling out to `kubectl`. It infers a pod's "role" (driver/executor/history-server/dashboard/submitter) from labels/name for display purposes only — this is presentation logic, not something the scheduler relies on. `scripts/setup-ui.sh` builds the dashboard's Docker image from a *generated* temporary Dockerfile (not `dashboard/Dockerfile` directly — see `TEMP_DIR` handling) that copies `dashboard/` and `jobs/` together; check that generation logic if `dashboard/Dockerfile` and `setup-ui.sh` drift apart.

**Naming constraints**: Kubernetes object names must be lowercase alphanumeric+dashes, so job filenames using underscores (e.g. `simple_counter.py`) get their underscores translated to dashes for the K8s Job name (`tr '_' '-'` in `submit-job.sh`; `re.sub` sanitization in the dashboard's upload handler). Keep this in mind when adding new jobs or changing naming logic.

**Local-cluster assumptions baked into the scripts**: `imagePullPolicy: Never` everywhere (images must be built/loaded into the local cluster, never pulled from a registry), and NodePort services with fixed ports (30050 dashboard, 30080 history server, 30150 Spark Connect gRPC, 30151 Spark Connect UI) rather than Ingress/LoadBalancer. `setup-ui.sh` detects OrbStack/minikube/kind to print the right access URL but always falls back to port-forwarding instructions.

## Adding a new Spark job

1. Add `jobs/<name>.py` with a `main()` guarded by `if __name__ == "__main__":`, using `SparkSession.builder.appName(...).getOrCreate()` (see `jobs/simple_counter.py` / `jobs/word_count.py` for the expected shape/logging style).
2. Run `./scripts/submit-job.sh <name>` — it rebuilds the image automatically, so no separate build step is needed.
3. To also make it runnable via the Spark Operator, add `jobs/operator/spark-app-<name-with-dashes>.yaml` (copy an existing one in that directory and adjust `metadata.name` and `mainApplicationFile`), then run `./scripts/submit-job-operator.sh <name>`.
