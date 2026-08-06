# Spark on Kubernetes - Simple Setup

A minimal, production-ready setup for running Apache Spark jobs on Kubernetes.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Kubernetes Cluster                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │   Driver     │  │  Executor 1  │  │  Executor 2  │          │
│  │    Pod       │──│    Pod       │──│    Pod       │          │
│  │              │  │              │  │              │          │
│  │ spark-submit │  │  Worker      │  │  Worker      │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
│         │                 │                 │                   │
│         └─────────────────┴─────────────────┘                   │
│                     Spark Context                               │
└─────────────────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Docker
- kubectl
- minikube or kind

### 1. Setup the Cluster

```bash
./scripts/setup-cluster.sh
```

This will:
- Start a local Kubernetes cluster (minikube or kind)
- Build the Spark Docker image
- Configure RBAC for Spark

### 2. Submit a Job

```bash
./scripts/submit-job.sh simple_counter
```

### 3. Watch the Magic

```bash
kubectl get pods -n spark -w
```

You'll see:
1. A driver pod spin up
2. Executor pods created automatically
3. Executors process data in parallel
4. Pods terminate after completion

## Available Jobs

| Job | Description |
|-----|-------------|
| `simple_counter` | Basic RDD operations with 1M numbers |
| `word_count` | Classic MapReduce word count example |

## Creating Your Own Jobs

1. Create a Python file in `jobs/`:

```python
# jobs/my_job.py
from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder.appName("MyJob").getOrCreate()

    # Your Spark code here
    df = spark.range(1000)
    df.show()

    spark.stop()

if __name__ == "__main__":
    main()
```

2. Submit it:

```bash
./scripts/submit-job.sh my_job
```

## Project Structure

```
spark-k8s-simple/
├── Dockerfile           # Spark image with jobs
├── jobs/                # Your Spark jobs
│   ├── simple_counter.py
│   └── word_count.py
├── k8s/                 # Kubernetes manifests
│   ├── namespace.yaml
│   ├── rbac.yaml
│   └── spark-job-*.yaml
└── scripts/             # Helper scripts
    ├── setup-cluster.sh
    ├── submit-job.sh
    └── cleanup.sh
```

## Configuration

### Executor Resources

Edit `scripts/submit-job.sh` to adjust:

```yaml
spark.executor.instances=2    # Number of workers
spark.executor.memory=512m    # Memory per executor
spark.executor.cores=1        # CPU cores per executor
spark.driver.memory=512m      # Driver memory
```

### For Larger Jobs

```yaml
spark.executor.instances=4
spark.executor.memory=2g
spark.executor.cores=2
spark.driver.memory=2g
```

## Alternative: Spark Operator (experimental)

Jobs can also be submitted declaratively via the [Kubeflow Spark Operator](https://github.com/kubeflow/spark-operator) (`SparkApplication` CRD) instead of the direct `spark-submit` flow above. Installed with plain `kubectl apply -f` — the operator's manifests are vendored in `k8s/spark-operator-crds.yaml` / `k8s/spark-operator.yaml`, so no Helm is needed to install or run it (Helm was only used once, offline, to generate those files).

```bash
# One-time: install the operator (after setup-cluster.sh)
./scripts/setup-operator.sh

# Submit a job as a SparkApplication
./scripts/submit-job-operator.sh simple_counter

# Watch it
kubectl get sparkapplication -n spark -w
```

This coexists with `submit-job.sh` — same jobs, same image, same event log PVC (so the History Server shows both). See `CLAUDE.md` for details on how the two paths differ.

### Spark Connect

The Spark Operator also supports a `SparkConnect` CRD for running a persistent Spark Connect server — clients connect remotely over gRPC instead of submitting a job that runs and exits.

```bash
# One-time: install the operator (after setup-cluster.sh), if not already done
./scripts/setup-operator.sh

# Deploy the Spark Connect server (stays running - not a one-shot job)
./scripts/setup-connect-server.sh

# Check it
kubectl get sparkconnect -n spark
```

The script prints connection instructions for both the client (`sc://...:15002`) and the Spark UI (`http://...:4040`, with a "Connect" tab). On minikube it's usually more reliable to port-forward:

```bash
kubectl port-forward -n spark svc/spark-connect 15002:15002 4040:4040
```

Then, from your local machine (`pip install "pyspark[connect]==3.5.3"` — the `[connect]` extra pulls in grpcio/pandas/pyarrow, required by the Connect client):

```bash
python connect_client_example.py
```

While the server is up, the Spark UI (port 4040) shows it live; the History Server (`http://localhost:18080`) also lists it as an "incomplete application" since it shares the same event log PVC. Tear it down with `kubectl delete sparkconnect spark-connect -n spark`, or `./scripts/cleanup.sh` for everything at once.

## Web UI

### Setup Dashboard & History Server

```bash
./scripts/setup-ui.sh
```

Then access:
- **Dashboard**: http://localhost:5000 - Real-time monitoring, job submission
- **History Server**: http://localhost:18080 - Completed job details, DAGs, stages

### Dashboard Features

- **Real-time Pod Monitoring** - Watch driver and executor pods spin up
- **Job Submission** - Submit jobs directly from the browser
- **Log Viewer** - View pod logs in real-time
- **Job Management** - Delete completed/failed jobs

### History Server Features

- **Job Details** - View completed job statistics
- **Stage DAG** - Visualize execution plan
- **Task Metrics** - Execution time, shuffle, memory usage
- **Event Timeline** - Job lifecycle events

## Commands

```bash
# View all pods
kubectl get pods -n spark

# View driver logs
kubectl logs -n spark -l spark-role=driver -f

# View executor logs
kubectl logs -n spark -l spark-role=executor -f

# Delete all jobs
kubectl delete jobs --all -n spark

# Clean up everything
./scripts/cleanup.sh
```

## Troubleshooting

### Pods stuck in Pending

Check resource availability:
```bash
kubectl describe pod <pod-name> -n spark
```

### Image pull errors

Ensure Docker image is loaded:
```bash
# For minikube
eval $(minikube docker-env)
docker images | grep spark-jobs

# For kind
kind load docker-image spark-jobs:latest --name spark-cluster
```

### OOM errors

Increase memory limits in `submit-job.sh`:
```
spark.executor.memory=1g
spark.driver.memory=1g
```

## How It Works

1. **Job Submission**: `submit-job.sh` creates a Kubernetes Job
2. **Driver Pod**: The job pod runs `spark-submit` which creates a driver pod
3. **Executor Pods**: The driver requests executor pods from K8s
4. **Processing**: Executors process data in parallel
5. **Cleanup**: Pods are deleted after completion

This is Spark's native Kubernetes integration - no external schedulers needed.
