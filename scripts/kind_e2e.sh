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
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/agui-harness-e2e"
mkdir -p "$CACHE_DIR"
# kind extraMounts must be visible to the Docker VM, not only macOS /var/folders.
BIN_DIR=$(mktemp -d "$CACHE_DIR/kind.XXXXXX")

cleanup() {
  set +e
  if [ -n "$FORWARD_PID" ]; then
    kill "$FORWARD_PID" 2>/dev/null || true
  fi
  if [[ "${KEEP_KIND:-0}" != "1" ]]; then
    kubectl --kubeconfig "$KUBECONFIG" delete namespace "$NAMESPACE" --ignore-not-found=true --wait=false 2>/dev/null
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" 2>/dev/null
    rm -f "$KUBECONFIG"
    rm -rf "$BIN_DIR"
  else
    echo "Preserved kind assets in $BIN_DIR and kubeconfig $KUBECONFIG"
  fi
}
trap cleanup EXIT

echo "Downloading gVisor tarball..."
cd "$BIN_DIR"
case "$(uname -m)" in
  x86_64) GVISOR_ARCH=x86_64 ;;
  arm64|aarch64) GVISOR_ARCH=aarch64 ;;
  *) echo "Unsupported gVisor architecture: $(uname -m)" >&2; exit 1 ;;
esac
GVISOR_URL=${GVISOR_URL:-https://github.com/google/gvisor/releases/download/release-20261109.0/gvisor-${GVISOR_ARCH}.tar.zstd}
if [[ -n "${GVISOR_TARBALL:-}" ]]; then
  cp "$GVISOR_TARBALL" gvisor.tar.zstd
else
  "$REPO_ROOT/.venv/bin/python" "$REPO_ROOT/scripts/download_file.py" "$GVISOR_URL" gvisor.tar.zstd
fi
tar -xf gvisor.tar.zstd
chmod +x runsc containerd-shim-runsc-v1

echo "Rendering kind config..."
sed -e "s|RUNSC_PATH|$BIN_DIR/runsc|" -e "s|RUNSC_SHIM_PATH|$BIN_DIR/containerd-shim-runsc-v1|" -e "s|GVISOR_BIN_PATH|$BIN_DIR/gvisor-bin|" "$REPO_ROOT/deploy/kind-gvisor.yaml" > "$BIN_DIR/kind.yaml"

echo "Creating kind cluster..."
kind create cluster --name "$CLUSTER" --config "$BIN_DIR/kind.yaml" --kubeconfig "$KUBECONFIG"

echo "Building Docker images..."
cd "$REPO_ROOT"
if [[ "${SKIP_IMAGE_BUILD:-0}" != "1" ]]; then
  docker build --pull=false -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
  docker build --pull=false -f deploy/runner.Dockerfile -t agui-harness-runner:local .
fi

echo "Loading images into kind..."
kind load docker-image --name "$CLUSTER" agui-harness-control:local agui-harness-runner:local

echo "Creating namespace..."
kubectl --kubeconfig "$KUBECONFIG" create namespace "$NAMESPACE"

echo "Applying manifests..."
kubectl --kubeconfig "$KUBECONFIG" apply -f deploy/kubernetes.yaml -n "$NAMESPACE"
kubectl --kubeconfig "$KUBECONFIG" apply -f deploy/mock-upstream.yaml -n "$NAMESPACE"

echo "Waiting for control plane to be ready..."
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/agui-harness-control --timeout=180s
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/litellm --timeout=180s

echo "Verifying runner-to-upstream network..."
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" delete pod agui-harness-network-probe --ignore-not-found --wait=true
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" run agui-harness-network-probe \
  --image=agui-harness-runner:local \
  --labels=app=agui-harness-runner \
  --restart=Never \
  --command -- python -c 'import httpx, time
for _ in range(120):
    try:
        if httpx.get("http://litellm:4000/healthz", timeout=1, trust_env=False).status_code == 200:
            break
    except Exception:
        pass
    time.sleep(1)
else:
    raise SystemExit("runner-to-upstream network is not ready")'
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" wait --for=jsonpath='{.status.phase}'=Succeeded pod/agui-harness-network-probe --timeout=180s
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" delete pod agui-harness-network-probe --wait=true

echo "Starting port forward..."
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" port-forward deployment/agui-harness-control 18000:8000 &
FORWARD_PID=$!

# Wait for port forward to be ready
for _ in {1..30}; do
  if env -u ALL_PROXY -u all_proxy -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy curl -fsS --max-time 2 http://127.0.0.1:18000/healthz >/dev/null; then
    break
  fi
  sleep 1
done
env -u ALL_PROXY -u all_proxy -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy curl -fsS --max-time 2 http://127.0.0.1:18000/healthz >/dev/null

echo "Running tests..."
cd "$REPO_ROOT"
env -u ALL_PROXY -u all_proxy -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy AH_TEST_BASE_URL=http://127.0.0.1:18000 NAMESPACE="$NAMESPACE" .venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v
