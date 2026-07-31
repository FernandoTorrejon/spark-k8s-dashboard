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
# K8s/SparkApplication names must be lowercase alphanumeric with dashes
JOB_NAME=$(echo "$JOB_FILE" | tr '_' '-')
APP_MANIFEST="$PROJECT_DIR/jobs/operator/spark-app-${JOB_NAME}.yaml"

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║        SPARK JOB SUBMISSION VIA SPARK OPERATOR              ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Validate job source exists
if [ ! -f "$PROJECT_DIR/jobs/${JOB_FILE}.py" ]; then
    print_error "Job file not found: jobs/${JOB_FILE}.py"
    echo ""
    echo "Available jobs:"
    ls -1 "$PROJECT_DIR/jobs/"*.py 2>/dev/null | xargs -I {} basename {} .py | sed 's/^/  - /'
    exit 1
fi

# Validate a matching SparkApplication manifest exists
if [ ! -f "$APP_MANIFEST" ]; then
    print_error "SparkApplication manifest not found: jobs/operator/spark-app-${JOB_NAME}.yaml"
    echo ""
    echo "Available SparkApplication manifests:"
    ls -1 "$PROJECT_DIR/jobs/operator/"*.yaml 2>/dev/null | xargs -I {} basename {} | sed 's/^/  - /'
    exit 1
fi

# Make sure the operator is installed
if ! kubectl get crd sparkapplications.sparkoperator.k8s.io &> /dev/null; then
    print_error "Spark Operator CRD not found. Run ./scripts/setup-operator.sh first."
    exit 1
fi

# The SparkApplication manifests mount the "spark-history-pvc" PVC for event
# logs (k8s/spark-history-server.yaml). Without it the driver pod is created
# but gets stuck in Pending forever (FailedScheduling: persistentvolumeclaim
# "spark-history-pvc" not found) with no further events - fail fast instead.
if ! kubectl get pvc spark-history-pvc -n spark &> /dev/null; then
    print_error "PersistentVolumeClaim 'spark-history-pvc' not found in namespace 'spark'."
    echo "  Create it first: kubectl apply -f k8s/spark-history-server.yaml"
    echo "  (or run ./scripts/setup-ui.sh, which applies it as part of the History Server setup)"
    exit 1
fi

print_step "Submitting job: ${JOB_NAME} (via Spark Operator)"

# Check if minikube is running and set docker env (suppress errors)
if command -v minikube &> /dev/null && minikube status 2>/dev/null | grep -q "Running"; then
    eval $(minikube docker-env) 2>/dev/null
fi

# Rebuild image to include latest job files - the operator still runs the
# job code baked into the image, same as the native spark-submit flow
print_step "Rebuilding Docker image with latest jobs..."
cd "$PROJECT_DIR"
docker build -t spark-jobs:latest . -q

# Load into kind if using kind
if command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "spark-cluster"; then
    kind load docker-image spark-jobs:latest --name spark-cluster 2>/dev/null
fi

# Clean up any previous run with the same name
kubectl delete sparkapplication "${JOB_NAME}" -n spark --ignore-not-found 2>/dev/null || true

print_step "Applying SparkApplication..."
kubectl apply -f "$APP_MANIFEST"

print_success "SparkApplication submitted: ${JOB_NAME}"

print_step "Waiting for driver pod to start..."
sleep 3

# Find the driver pod (the operator uses Spark's native K8s backend under the
# hood, so the standard spark-role=driver label is still set)
DRIVER_POD=""
for i in {1..30}; do
    DRIVER_POD=$(kubectl get pods -n spark -l "spark-role=driver,spark-app-name=${JOB_NAME}" --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[-1].metadata.name}' 2>/dev/null || echo "")
    if [ -n "$DRIVER_POD" ]; then
        break
    fi
    sleep 2
done

if [ -z "$DRIVER_POD" ]; then
    print_warning "Driver pod not found yet. Checking SparkApplication status..."
    kubectl get sparkapplication "${JOB_NAME}" -n spark
    echo ""
    echo "To follow logs manually:"
    echo "  kubectl logs -n spark -l spark-role=driver,spark-app-name=${JOB_NAME} -f"
    exit 0
fi

print_success "Driver pod found: $DRIVER_POD"

print_step "Streaming driver logs (Ctrl+C to stop)..."
echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Wait for pod to be ready; track whether it actually became Ready instead of
# just timing out, so we don't print a false "success" below.
if kubectl wait --for=condition=Ready pod/$DRIVER_POD -n spark --timeout=120s 2>/dev/null; then
    POD_READY=true
else
    POD_READY=false
fi

# Follow logs
kubectl logs -n spark $DRIVER_POD -f 2>/dev/null || kubectl logs -n spark $DRIVER_POD 2>/dev/null || echo "Waiting for logs..."

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""

if [ "$POD_READY" = true ]; then
    print_success "Job execution complete!"
else
    print_warning "Driver pod never became Ready within 120s - it may still be Pending/stuck."
    echo ""
    kubectl get pod "$DRIVER_POD" -n spark
    echo ""
    echo "Check why:"
    echo "  kubectl describe pod ${DRIVER_POD} -n spark"
fi

echo ""
echo "Commands:"
echo "  View SparkApplication:   kubectl get sparkapplication ${JOB_NAME} -n spark"
echo "  Describe SparkApplication: kubectl describe sparkapplication ${JOB_NAME} -n spark"
echo "  Delete SparkApplication: kubectl delete sparkapplication ${JOB_NAME} -n spark"
