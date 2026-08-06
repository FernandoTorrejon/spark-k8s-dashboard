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

APP_MANIFEST="$PROJECT_DIR/jobs/operator/spark-connect-server.yaml"
APP_NAME="spark-connect"

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║        SPARK CONNECT SERVER (VIA SPARK OPERATOR)             ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Make sure the operator (and its SparkConnect CRD) is installed
if ! kubectl get crd sparkconnects.sparkoperator.k8s.io &> /dev/null; then
    print_error "SparkConnect CRD not found. Run ./scripts/setup-operator.sh first."
    exit 1
fi

# The manifest mounts the "spark-history-pvc" PVC for event logs (same as
# the SparkApplication jobs) - without it the server pod is created but gets
# stuck in Pending forever. Fail fast instead.
if ! kubectl get pvc spark-history-pvc -n spark &> /dev/null; then
    print_error "PersistentVolumeClaim 'spark-history-pvc' not found in namespace 'spark'."
    echo "  Create it first: kubectl apply -f k8s/spark-history-server.yaml"
    echo "  (or run ./scripts/setup-ui.sh, which applies it as part of the History Server setup)"
    exit 1
fi

print_step "Deploying Spark Connect server"

# Check if minikube is running and set docker env (suppress errors)
if command -v minikube &> /dev/null && minikube status 2>/dev/null | grep -q "Running"; then
    eval $(minikube docker-env) 2>/dev/null
fi

# Rebuild image to include latest jobs - the connect server itself doesn't
# run anything under jobs/, but this keeps spark-jobs:latest consistent with
# the other submission paths that use it
print_step "Rebuilding Docker image..."
cd "$PROJECT_DIR"
docker build -t spark-jobs:latest . -q

# Load into kind if using kind
if command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "spark-cluster"; then
    kind load docker-image spark-jobs:latest --name spark-cluster 2>/dev/null
fi

# Clean up any previous server instance
kubectl delete sparkconnect "${APP_NAME}" -n spark --ignore-not-found 2>/dev/null || true

print_step "Applying SparkConnect..."
kubectl apply -f "$APP_MANIFEST"

print_success "SparkConnect submitted: ${APP_NAME}"

print_step "Waiting for server pod to start..."

# Unlike SparkApplication (spark-role=driver, name <app>-<hash>-driver), the
# SparkConnect server pod always gets the fixed name "spark-connect-server"
# and label spark-role=connect-server - confirmed against a live deploy.
SERVER_POD="spark-connect-server"
POD_FOUND=false
for i in {1..30}; do
    if kubectl get pod "$SERVER_POD" -n spark &> /dev/null; then
        POD_FOUND=true
        break
    fi
    sleep 2
done

if [ "$POD_FOUND" = false ]; then
    print_warning "Server pod not found yet. Checking SparkConnect status..."
    kubectl get sparkconnect "${APP_NAME}" -n spark
    echo ""
    echo "Check manually:"
    echo "  kubectl get pods -n spark -l spark-role=connect-server"
    echo "  kubectl describe sparkconnect ${APP_NAME} -n spark"
    exit 0
fi

print_success "Server pod found: $SERVER_POD"

# Poll pod phase directly instead of `kubectl wait --for=condition=Ready`:
# the pod-level Ready condition can stay false indefinitely for Spark driver
# pods (readiness gate quirk seen with the SparkApplication flow too), even
# once the container is genuinely Running.
POD_RUNNING=false
for i in {1..30}; do
    PHASE=$(kubectl get pod "$SERVER_POD" -n spark -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
    if [ "$PHASE" = "Running" ]; then
        POD_RUNNING=true
        break
    fi
    sleep 2
done

echo ""
if [ "$POD_RUNNING" = true ]; then
    print_success "Server is Running!"
else
    print_warning "Server pod did not reach Running within 60s - check its status:"
    kubectl get pod "$SERVER_POD" -n spark
    echo "  kubectl describe pod ${SERVER_POD} -n spark"
fi

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Spark Connect is a persistent server - this script does not stream"
echo "logs or wait for it to finish. Connect a client whenever you're ready:"
echo ""

if command -v minikube &> /dev/null && minikube status 2>/dev/null | grep -q "Running"; then
    MINIKUBE_IP=$(minikube ip 2>/dev/null || echo "")
    if [ -n "$MINIKUBE_IP" ]; then
        echo "Direct (NodePort):"
        echo "  Client: sc://${MINIKUBE_IP}:30150"
        echo "  UI:     http://${MINIKUBE_IP}:30151"
        echo ""
    fi
fi

echo "Port-forward (more reliable on OrbStack/WSL/Docker Desktop):"
echo "  kubectl port-forward -n spark svc/spark-connect 15002:15002 4040:4040"
echo "  Client: sc://localhost:15002"
echo "  UI:     http://localhost:4040"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "Commands:"
echo "  View SparkConnect:      kubectl get sparkconnect ${APP_NAME} -n spark"
echo "  Describe SparkConnect:  kubectl describe sparkconnect ${APP_NAME} -n spark"
echo "  View server logs:       kubectl logs -n spark ${SERVER_POD} -f"
echo "  Delete SparkConnect:    kubectl delete sparkconnect ${APP_NAME} -n spark"
echo ""
