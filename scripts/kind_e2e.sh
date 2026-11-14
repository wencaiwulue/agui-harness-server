#!/usr/bin/env bash
set -euo pipefail
CLUSTER="agui-harness-e2e"
NAMESPACE="agui-harness-e2e"
cleanup() {
  kubectl delete namespace "$NAMESPACE" --ignore-not-found=true --wait=false
  if [[ "${KEEP_KIND:-0}" != "1" ]]; then kind delete cluster --name "$CLUSTER"; fi
}
trap cleanup EXIT
BIN_DIR=$(mktemp -d)
curl -fsSL https://storage.googleapis.com/gvisor/releases/release/latest/runsc -o "$BIN_DIR/runsc"
chmod 0755 "$BIN_DIR/runsc"
sed "s|RUNSC_PATH|$BIN_DIR/runsc|" deploy/kind-gvisor.yaml > "$BIN_DIR/kind.yaml"
kind create cluster --name "$CLUSTER" --config "$BIN_DIR/kind.yaml"
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/runner.Dockerfile -t agui-harness-runner:local .
kind load docker-image --name "$CLUSTER" agui-harness-control:local agui-harness-runner:local
kubectl create namespace "$NAMESPACE"
kubectl apply -f deploy/kubernetes.yaml -n "$NAMESPACE"
kubectl apply -f deploy/mock-upstream.yaml -n "$NAMESPACE"
kubectl -n "$NAMESPACE" rollout status deployment/agui-harness-control --timeout=180s
kubectl -n "$NAMESPACE" port-forward deployment/agui-harness-control 18000:8000 &
FORWARD_PID=$!
trap 'kill "$FORWARD_PID" 2>/dev/null || true; cleanup' EXIT
AH_TEST_BASE_URL=http://127.0.0.1:18000 python -m pytest tests/e2e/test_cluster_smoke.py -v
