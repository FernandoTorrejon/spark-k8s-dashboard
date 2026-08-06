#!/bin/bash
set -e

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

print_step() { echo -e "\n${BLUE}==>${NC} $1"; }
print_success() { echo -e "${GREEN}✓${NC} $1"; }
print_warning() { echo -e "${YELLOW}!${NC} $1"; }

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║              SPARK ON KUBERNETES - CLEANUP                 ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Clean up Spark resources
print_step "Cleaning up Spark jobs and pods..."
kubectl delete jobs --all -n spark 2>/dev/null || true
kubectl delete sparkapplications --all -n spark 2>/dev/null || true
kubectl delete sparkconnects --all -n spark 2>/dev/null || true
kubectl delete pods --all -n spark 2>/dev/null || true
print_success "Spark resources cleaned"

# Optionally delete namespace
read -p "Delete spark namespace? (y/N) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    kubectl delete namespace spark 2>/dev/null || true
    print_success "Namespace deleted"
fi

# Optionally stop cluster
read -p "Stop/delete the Kubernetes cluster? (y/N) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    if command -v minikube &> /dev/null && minikube status | grep -q "Running"; then
        minikube stop
        print_success "Minikube stopped"
    elif command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "spark-cluster"; then
        kind delete cluster --name spark-cluster
        print_success "Kind cluster deleted"
    fi
fi

echo ""
print_success "Cleanup complete!"
