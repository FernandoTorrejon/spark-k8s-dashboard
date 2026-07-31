#!/bin/bash
set -e

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

print_step() { echo -e "\n${BLUE}==>${NC} $1"; }
print_success() { echo -e "${GREEN}✓${NC} $1"; }
print_warning() { echo -e "${YELLOW}!${NC} $1"; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║           SPARK DASHBOARD & HISTORY SERVER SETUP           ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""

# Build Dashboard image
print_step "Building Dashboard Docker image..."
cd "$PROJECT_DIR"

# Create a temporary build context
TEMP_DIR=$(mktemp -d)
cp -r dashboard/* "$TEMP_DIR/"
cp -r jobs "$TEMP_DIR/"

# Create proper Dockerfile
cat > "$TEMP_DIR/Dockerfile" << 'EOF'
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY templates/ templates/
COPY jobs/ /app/jobs/

ENV FLASK_APP=app.py
ENV SPARK_NAMESPACE=spark
ENV JOBS_DIR=/app/jobs

EXPOSE 5000

CMD ["gunicorn", "--bind", "0.0.0.0:5000", "--workers", "2", "--threads", "4", "app:app"]
EOF

docker build -t spark-dashboard:latest "$TEMP_DIR"
rm -rf "$TEMP_DIR"
print_success "Dashboard image built"

# Deploy History Server
print_step "Deploying Spark History Server..."
kubectl apply -f "$PROJECT_DIR/k8s/spark-history-server.yaml"
print_success "History Server deployed"

# Deploy Dashboard
print_step "Deploying Spark Dashboard..."
kubectl apply -f "$PROJECT_DIR/k8s/dashboard.yaml"
print_success "Dashboard deployed"

# Wait for deployments
print_step "Waiting for deployments to be ready..."
kubectl rollout status deployment/spark-history-server -n spark --timeout=120s 2>/dev/null || true
kubectl rollout status deployment/spark-dashboard -n spark --timeout=120s 2>/dev/null || true

# Get access URLs
print_step "Getting access URLs..."

# Check if using OrbStack, minikube, or kind
DASHBOARD_URL=""
HISTORY_URL=""

if kubectl config current-context 2>/dev/null | grep -q "orbstack"; then
    # OrbStack - use port-forward or direct IP
    DASHBOARD_URL="http://localhost:30050"
    HISTORY_URL="http://localhost:30080"
elif command -v minikube &> /dev/null && minikube status 2>/dev/null | grep -q "Running"; then
    MINIKUBE_IP=$(minikube ip)
    DASHBOARD_URL="http://${MINIKUBE_IP}:30050"
    HISTORY_URL="http://${MINIKUBE_IP}:30080"
else
    # Default to localhost with NodePort
    DASHBOARD_URL="http://localhost:30050"
    HISTORY_URL="http://localhost:30080"
fi

echo ""
echo "╔════════════════════════════════════════════════════════════╗"
echo "║                    UI SETUP COMPLETE!                      ║"
echo "╚════════════════════════════════════════════════════════════╝"
echo ""
echo "Access URLs:"
echo ""
echo "  Dashboard:      $DASHBOARD_URL"
echo "  History Server: $HISTORY_URL"
echo ""
echo "If URLs don't work, use port-forwarding:"
echo ""
echo "  kubectl port-forward svc/spark-dashboard 5000:5000 -n spark &"
echo "  kubectl port-forward svc/spark-history-server 18080:18080 -n spark &"
echo ""
echo "Then access:"
echo "  Dashboard:      http://localhost:5000"
echo "  History Server: http://localhost:18080"
echo ""

# Auto port-forward option
read -p "Start port-forwarding now? (Y/n) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Nn]$ ]]; then
    print_step "Starting port-forwards..."
    kubectl port-forward svc/spark-dashboard 5000:5000 -n spark &
    kubectl port-forward svc/spark-history-server 18080:18080 -n spark &
    sleep 2
    echo ""
    print_success "Port-forwards started!"
    echo ""
    echo "  Dashboard:      http://localhost:5000"
    echo "  History Server: http://localhost:18080"
    echo ""
    echo "Press Ctrl+C to stop port-forwarding"

    # Open in browser
    if command -v open &> /dev/null; then
        open "http://localhost:5000" 2>/dev/null || true
    fi

    # Wait for Ctrl+C
    wait
fi
