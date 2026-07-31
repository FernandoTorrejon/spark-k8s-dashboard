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
echo "║         KUBEFLOW SPARK OPERATOR - SETUP                    ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Check for required tools
print_step "Checking prerequisites..."

if ! command -v kubectl &> /dev/null; then
    print_error "kubectl not found. Please install kubectl first."
    exit 1
fi
print_success "kubectl found"

if ! kubectl get namespace spark &> /dev/null; then
    print_error "Namespace 'spark' not found. Run ./scripts/setup-cluster.sh first."
    exit 1
fi
print_success "Namespace 'spark' exists"

# Install the operator's CRDs first (SparkApplication, ScheduledSparkApplication,
# SparkConnect) - these are vendored from the kubeflow/spark-operator Helm chart
# so no Helm/network dependency is needed at install time. See the header of
# k8s/spark-operator-crds.yaml for how to regenerate them.
#
# --server-side is required here: these CRDs' OpenAPI schemas are large enough
# that client-side `kubectl apply` fails trying to store the whole object in the
# kubectl.kubernetes.io/last-applied-configuration annotation (262144 byte cap).
# Server-side apply doesn't use that annotation at all. --force-conflicts lets
# this script re-run safely even if a previous run applied client-side.
print_step "Applying Spark Operator CRDs..."
kubectl apply --server-side --force-conflicts -f "$PROJECT_DIR/k8s/spark-operator-crds.yaml"
print_success "CRDs applied"

# Install the operator's controller, webhook, RBAC and Service (also vendored,
# scoped to watch the "spark" namespace - see k8s/spark-operator.yaml header).
# This file mixes namespaces on purpose (spark-operator for the control plane,
# spark for the Role/RoleBinding pairs letting it manage SparkApplication-owned
# resources there) - every namespaced object carries its own explicit
# metadata.namespace, so no -n flag is passed here (kubectl apply -f -n rejects
# a file whose objects don't all match that single namespace).
print_step "Applying Spark Operator (namespace: spark-operator, watching: spark)..."
kubectl apply --server-side --force-conflicts -f "$PROJECT_DIR/k8s/spark-operator.yaml"
print_success "Spark Operator applied"

print_step "Waiting for Spark Operator deployments to be ready..."
kubectl rollout status deployment/spark-operator-controller -n spark-operator --timeout=120s
kubectl rollout status deployment/spark-operator-webhook -n spark-operator --timeout=120s

# Verify the CRD landed and the operator pods are healthy
print_step "Verifying installation..."

if kubectl get crd sparkapplications.sparkoperator.k8s.io &> /dev/null; then
    print_success "CRD 'sparkapplications.sparkoperator.k8s.io' installed"
else
    print_error "CRD 'sparkapplications.sparkoperator.k8s.io' not found"
    exit 1
fi

echo ""
kubectl get pods -n spark-operator

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║              SPARK OPERATOR SETUP COMPLETE!                ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""
echo "Next steps:"
echo "  1. Submit a job:  ./scripts/submit-job-operator.sh simple_counter"
echo "  2. Watch it:      kubectl get sparkapplication -n spark -w"
echo ""
