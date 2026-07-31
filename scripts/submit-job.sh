#!/bin/bash
set -e

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

print_step() { echo -e "\n${BLUE}==>${NC} $1"; }
print_success() { echo -e "${GREEN}✓${NC} $1"; }
print_warning() { echo -e "${YELLOW}!${NC} $1"; }
print_error() { echo -e "${RED}✗${NC} $1"; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

JOB_FILE="${1:-simple_counter}"
# K8s names must be lowercase alphanumeric with dashes
JOB_NAME=$(echo "$JOB_FILE" | tr '_' '-')
TIMESTAMP=$(date +%s)

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║           SPARK JOB SUBMISSION TO KUBERNETES               ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Validate job exists
if [ ! -f "$PROJECT_DIR/jobs/${JOB_FILE}.py" ]; then
    print_error "Job file not found: jobs/${JOB_FILE}.py"
    echo ""
    echo "Available jobs:"
    ls -1 "$PROJECT_DIR/jobs/"*.py 2>/dev/null | xargs -I {} basename {} .py | sed 's/^/  - /'
    exit 1
fi

print_step "Submitting job: ${JOB_NAME}"

# Check if minikube is running and set docker env (suppress errors)
if command -v minikube &> /dev/null && minikube status 2>/dev/null | grep -q "Running"; then
    eval $(minikube docker-env) 2>/dev/null
fi

# Rebuild image to include latest job files
print_step "Rebuilding Docker image with latest jobs..."
cd "$PROJECT_DIR"
docker build -t spark-jobs:latest . -q

# Load into kind if using kind
if command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "spark-cluster"; then
    kind load docker-image spark-jobs:latest --name spark-cluster 2>/dev/null
fi

# Clean up any previous job with same name
JOB_UNIQUE_NAME="spark-${JOB_NAME}-${TIMESTAMP}"
kubectl delete job "spark-${JOB_NAME}" -n spark 2>/dev/null || true

print_step "Creating Spark job..."

# Submit job using kubectl
kubectl apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${JOB_UNIQUE_NAME}
  namespace: spark
spec:
  backoffLimit: 1
  ttlSecondsAfterFinished: 600
  template:
    metadata:
      labels:
        app: spark-job
        spark-job: ${JOB_NAME}
    spec:
      serviceAccountName: spark
      restartPolicy: Never
      containers:
        - name: spark-driver
          image: spark-jobs:latest
          imagePullPolicy: Never
          command:
            - /opt/spark/bin/spark-submit
          args:
            - --master
            - k8s://https://kubernetes.default.svc:443
            - --deploy-mode
            - cluster
            - --name
            - ${JOB_NAME}
            - --conf
            - spark.kubernetes.container.image=spark-jobs:latest
            - --conf
            - spark.kubernetes.container.image.pullPolicy=Never
            - --conf
            - spark.kubernetes.namespace=spark
            - --conf
            - spark.kubernetes.authenticate.driver.serviceAccountName=spark
            - --conf
            - spark.executor.instances=2
            - --conf
            - spark.executor.memory=512m
            - --conf
            - spark.executor.cores=1
            - --conf
            - spark.driver.memory=512m
            - --conf
            - spark.driver.cores=1
            - --conf
            - spark.kubernetes.executor.deleteOnTermination=true
            - --conf
            - spark.eventLog.enabled=true
            - --conf
            - spark.eventLog.dir=/tmp/spark-events
            - --conf
            - spark.kubernetes.driver.volumes.persistentVolumeClaim.spark-events.mount.path=/tmp/spark-events
            - --conf
            - spark.kubernetes.driver.volumes.persistentVolumeClaim.spark-events.options.claimName=spark-history-pvc
            - local:///opt/spark/jobs/${JOB_FILE}.py
          resources:
            requests:
              memory: "256Mi"
              cpu: "250m"
            limits:
              memory: "512Mi"
              cpu: "500m"
EOF

print_success "Job submitted: ${JOB_UNIQUE_NAME}"

print_step "Waiting for driver pod to start..."
sleep 3

# Find the driver pod
DRIVER_POD=""
for i in {1..30}; do
    DRIVER_POD=$(kubectl get pods -n spark -l "spark-role=driver" --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[-1].metadata.name}' 2>/dev/null || echo "")
    if [ -n "$DRIVER_POD" ]; then
        break
    fi
    sleep 2
done

if [ -z "$DRIVER_POD" ]; then
    print_warning "Driver pod not found yet. Checking job pods..."
    kubectl get pods -n spark
    echo ""
    echo "To follow logs manually:"
    echo "  kubectl logs -n spark -l spark-role=driver -f"
    exit 0
fi

print_success "Driver pod found: $DRIVER_POD"

print_step "Streaming driver logs (Ctrl+C to stop)..."
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Wait for pod to be ready
kubectl wait --for=condition=Ready pod/$DRIVER_POD -n spark --timeout=120s 2>/dev/null || true

# Follow logs
kubectl logs -n spark $DRIVER_POD -f 2>/dev/null || kubectl logs -n spark $DRIVER_POD 2>/dev/null || echo "Waiting for logs..."

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
print_success "Job execution complete!"
echo ""
echo "Commands:"
echo "  View all pods:     kubectl get pods -n spark"
echo "  View job status:   kubectl get jobs -n spark"
echo "  Delete job:        kubectl delete job ${JOB_UNIQUE_NAME} -n spark"
