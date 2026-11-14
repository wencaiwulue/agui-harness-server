#!/usr/bin/env bash
set -euo pipefail

# Get repo root
cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO_ROOT=$(pwd)

CLUSTER="agui-harness-e2e"
NAMESPACE="agui-harness-e2e"
KUBECONFIG=$(mktemp)
export KUBECONFIG
FORWARD_PID=""
BIN_DIR=$(mktemp -d)

cleanup() {
  set +e
  if [ -n "$FORWARD_PID" ]; then
    kill "$FORWARD_PID" 2>/dev/null || true
  fi
  kubectl --kubeconfig "$KUBECONFIG" delete namespace "$NAMESPACE" --ignore-not-found=true --wait=false 2>/dev/null
  if [[ "${KEEP_KIND:-0}" != "1" ]]; then
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" 2>/dev/null
  fi
  rm -f "$KUBECONFIG"
  rm -rf "$BIN_DIR"
}
trap cleanup EXIT

echo "Downloading gVisor tarball..."
cd "$BIN_DIR"
curl -fsSL https://github.com/google/gvisor/releases/download/release-20261109.0/gvisor-aarch64.tar.zstd -o gvisor.tar.zstd
tar -xf gvisor.tar.zstd
ls -la
chmod +x runsc

echo "Rendering kind config..."
sed "s|RUNSC_PATH|$BIN_DIR/runsc|" "$REPO_ROOT/deploy/kind-gvisor.yaml" > "$BIN_DIR/kind.yaml"

echo "Creating kind cluster..."
kind create cluster --name "$CLUSTER" --config "$BIN_DIR/kind.yaml" --kubeconfig "$KUBECONFIG"

echo "Building Docker images..."
cd "$REPO_ROOT"
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/runner.Dockerfile -t agui-harness-runner:local .

echo "Loading images into kind..."
kind load docker-image --name "$CLUSTER" agui-harness-control:local agui-harness-runner:local --kubeconfig "$KUBECONFIG"

echo "Creating namespace..."
kubectl --kubeconfig "$KUBECONFIG" create namespace "$NAMESPACE"

echo "Applying manifests..."
kubectl --kubeconfig "$KUBECONFIG" apply -f deploy/kubernetes.yaml -n "$NAMESPACE"
kubectl --kubeconfig "$KUBECONFIG" apply -f deploy/mock-upstream.yaml -n "$NAMESPACE"

echo "Waiting for control plane to be ready..."
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/agui-harness-control --timeout=180s

echo "Starting port forward..."
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" port-forward deployment/agui-harness-control 18000:8000 &
FORWARD_PID=$!

# Wait for port forward to be ready
sleep 5

echo "Running tests..."
cd "$REPO_ROOT"
AH_TEST_BASE_URL=http://127.0.0.1:18000 NAMESPACE="$NAMESPACE" .venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v
