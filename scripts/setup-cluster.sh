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

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║         SPARK ON KUBERNETES - CLUSTER SETUP                ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Check for required tools
print_step "Checking prerequisites..."

if ! command -v kubectl &> /dev/null; then
    print_error "kubectl not found. Please install kubectl first."
    exit 1
fi
print_success "kubectl found"

# Check for minikube or kind
CLUSTER_TOOL=""
if command -v minikube &> /dev/null; then
    CLUSTER_TOOL="minikube"
    print_success "minikube found"
elif command -v kind &> /dev/null; then
    CLUSTER_TOOL="kind"
    print_success "kind found"
else
    print_error "Neither minikube nor kind found."
    echo ""
    echo "Please install one of:"
    echo "  - minikube: brew install minikube"
    echo "  - kind: brew install kind"
    exit 1
fi

if ! command -v docker &> /dev/null; then
    print_error "docker not found. Please install Docker first."
    exit 1
fi
print_success "docker found"

# Start or create cluster
print_step "Setting up Kubernetes cluster using $CLUSTER_TOOL..."

if [ "$CLUSTER_TOOL" = "minikube" ]; then
    # Check if minikube is running
    if minikube status | grep -q "Running"; then
        print_success "Minikube already running"
    else
        print_warning "Starting minikube..."
        minikube start --cpus=4 --memory=4096 --driver=docker
        print_success "Minikube started"
    fi

    # Point docker to minikube's docker daemon
    print_step "Configuring docker to use minikube..."
    eval $(minikube docker-env)
    print_success "Docker configured for minikube"

elif [ "$CLUSTER_TOOL" = "kind" ]; then
    # Check if kind cluster exists
    if kind get clusters 2>/dev/null | grep -q "spark-cluster"; then
        print_success "Kind cluster 'spark-cluster' already exists"
    else
        print_warning "Creating kind cluster..."
        kind create cluster --name spark-cluster --config - <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
EOF
        print_success "Kind cluster created"
    fi
fi

# Build Docker image
print_step "Building Spark jobs Docker image..."
cd "$PROJECT_DIR"
docker build -t spark-jobs:latest .

if [ "$CLUSTER_TOOL" = "kind" ]; then
    print_step "Loading image into kind cluster..."
    kind load docker-image spark-jobs:latest --name spark-cluster
fi

print_success "Docker image built and loaded"

# Apply Kubernetes resources
print_step "Applying Kubernetes resources..."

kubectl apply -f "$PROJECT_DIR/k8s/namespace.yaml"
print_success "Namespace created"

kubectl apply -f "$PROJECT_DIR/k8s/rbac.yaml"
print_success "RBAC configured"

# Wait for namespace to be ready
kubectl wait --for=jsonpath='{.status.phase}'=Active namespace/spark --timeout=30s

print_step "Verifying setup..."
echo ""
kubectl get all -n spark 2>/dev/null || echo "  (No resources yet - will be created when jobs run)"

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║                    SETUP COMPLETE!                         ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""
echo "Next steps:"
echo "  1. Submit a job:  ./scripts/submit-job.sh simple_counter"
echo "  2. Watch pods:    kubectl get pods -n spark -w"
echo ""
