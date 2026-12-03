#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO_ROOT=$(pwd)
CLUSTER="agui-harness-e2e"
NAMESPACE="agui-harness-e2e"
KUBECONFIG=$(mktemp)
export KUBECONFIG
FORWARD_PID=""
CACHE_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/agui-harness-e2e"
mkdir -p "$CACHE_DIR"
BIN_DIR=$(mktemp -d "$CACHE_DIR/helm-kind.XXXXXX")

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
sed -e "s|RUNSC_PATH|$BIN_DIR/runsc|" -e "s|RUNSC_SHIM_PATH|$BIN_DIR/containerd-shim-runsc-v1|" -e "s|GVISOR_BIN_PATH|$BIN_DIR/gvisor-bin|" "$REPO_ROOT/deploy/kind-gvisor.yaml" > "$BIN_DIR/kind.yaml"
kind create cluster --name "$CLUSTER" --config "$BIN_DIR/kind.yaml" --kubeconfig "$KUBECONFIG"

cd "$REPO_ROOT"
if [[ "${SKIP_IMAGE_BUILD:-0}" != "1" ]]; then
  docker build --pull=false \
    --build-arg PYTHON_IMAGE="${CONTROL_PYTHON_IMAGE:-python:3.11-slim}" \
    -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
  docker build --pull=false \
    --build-arg PYTHON_IMAGE="${HARNESS_PYTHON_IMAGE:-python:3.11-bookworm}" \
    --build-arg NODE_IMAGE="${HARNESS_NODE_IMAGE:-node:22-bookworm-slim}" \
    --build-arg NPM_REGISTRY="${NPM_REGISTRY:-https://registry.npmjs.org}" \
    -f deploy/harness.Dockerfile -t agui-harness-harness:local .
  docker build --pull=false \
    --build-arg PYTHON_IMAGE="${SANDBOX_PYTHON_IMAGE:-python:3.11-slim}" \
    -f deploy/sandbox.Dockerfile -t agui-harness-sandbox:local .
fi
kind load docker-image --name "$CLUSTER" \
  agui-harness-control:local agui-harness-harness:local agui-harness-sandbox:local

if [[ "${E2E_MIRROR:-0}" == "1" ]]; then
  # Some Docker/Colima DNS configurations cannot resolve registries from nodes.
  # Pull public dependencies through host mirrors and load them explicitly.
  CNPG_IMAGE=${CNPG_IMAGE:-ghcr.m.daocloud.io/cloudnative-pg/cloudnative-pg:1.30.2}
  case "$(uname -m)" in
    x86_64) E2E_PLATFORM=linux/amd64 ;;
    arm64|aarch64) E2E_PLATFORM=linux/arm64 ;;
  esac
  MIRROR_IMAGES=(
    "$CNPG_IMAGE"
    ghcr.m.daocloud.io/cloudnative-pg/postgresql:18.7-system-trixie
    docker.m.daocloud.io/temporalio/server:1.29.1
    docker.m.daocloud.io/temporalio/admin-tools:1.29.1-tctl-1.18.4-cli-1.5.0
    docker.m.daocloud.io/library/postgres:16-alpine
  )
  for image in "${MIRROR_IMAGES[@]}"; do
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      docker pull --platform "$E2E_PLATFORM" "$image"
    fi
    # Strip upstream multi-platform indexes and attestations before kind loads.
    docker buildx build --load --platform "$E2E_PLATFORM" \
      --provenance=false --sbom=false --tag "$image" - <<EOF
FROM $image
EOF
    kind load docker-image --name "$CLUSTER" "$image"
  done
fi

kubectl --kubeconfig "$KUBECONFIG" create namespace "$NAMESPACE"
CNPG_MANIFEST=${CNPG_MANIFEST:-https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.2.yaml}
kubectl --kubeconfig "$KUBECONFIG" apply --server-side --force-conflicts -f "$CNPG_MANIFEST"
CNPG_IMAGE=${CNPG_IMAGE:-ghcr.io/cloudnative-pg/cloudnative-pg:1.30.2}
kubectl --kubeconfig "$KUBECONFIG" set image deployment/cnpg-controller-manager manager="$CNPG_IMAGE" -n cnpg-system
if [[ "${E2E_MIRROR:-0}" == "1" ]]; then
  kubectl --kubeconfig "$KUBECONFIG" patch deployment cnpg-controller-manager -n cnpg-system \
    --type=json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"IfNotPresent"}]'
  kubectl --kubeconfig "$KUBECONFIG" set env deployment/cnpg-controller-manager \
    -n cnpg-system OPERATOR_IMAGE_NAME="$CNPG_IMAGE"
fi
kubectl --kubeconfig "$KUBECONFIG" wait --for=condition=available --timeout=300s deployment/cnpg-controller-manager -n cnpg-system
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" apply -f deploy/mock-upstream.yaml
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" create secret generic agui-litellm-credentials --from-literal=master-key=mock-master
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" create secret generic agui-postgres-credentials \
  --from-literal=username=agui \
  --from-literal=password=temporal \
  --from-literal=database-url='postgresql+psycopg://agui:temporal@agui-postgres-rw:5432/agui_harness?sslmode=require'
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" create secret generic agui-postgres-superuser \
  --from-literal=username=postgres --from-literal=password=temporal

helm repo add temporal https://go.temporal.io/helm-charts --force-update
helm repo update temporal
helm dependency build charts/agui-harness-server
helm lint charts/agui-harness-server
HELM_ARGS=(
  --set fullnameOverride=agui-harness
  --set 'workspaces.users={e2e,live-test}'
  --set litellm.baseUrl=http://litellm:4000
  --set images.control.registry=
  --set images.control.repository=agui-harness-control
  --set images.control.tag=local
  --set images.harness.registry=
  --set images.harness.repository=agui-harness-harness
  --set images.harness.tag=local
  --set images.sandbox.registry=
  --set images.sandbox.repository=agui-harness-sandbox
  --set images.sandbox.tag=local
)
if [[ "${E2E_MIRROR:-0}" == "1" ]]; then
  HELM_ARGS+=(-f charts/agui-harness-server/values-china.yaml)
fi
helm upgrade --install agui charts/agui-harness-server -n "$NAMESPACE" --timeout=600s "${HELM_ARGS[@]}"
# Reapplying the same release must be an idempotent upgrade.
helm upgrade agui charts/agui-harness-server -n "$NAMESPACE" --timeout=600s "${HELM_ARGS[@]}"
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" wait --for=condition=ready --timeout=600s cluster/agui-postgres
for component in frontend history matching worker; do
  kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status "deployment/agui-temporal-${component}" --timeout=600s
done
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/agui-harness-worker --timeout=600s
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/agui-harness-control --timeout=600s
kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" rollout status deployment/litellm --timeout=180s

# The optional China profile must render all public dependency mirrors.
helm template agui charts/agui-harness-server \
  -f charts/agui-harness-server/values-ha.yaml \
  -f charts/agui-harness-server/values-china.yaml > "$BIN_DIR/china.yaml"
grep -q 'docker.m.daocloud.io/temporalio/server:1.29.1' "$BIN_DIR/china.yaml"
grep -q 'ghcr.m.daocloud.io/cloudnative-pg/postgresql:18.7-system-trixie' "$BIN_DIR/china.yaml"
if [[ "${PULL_MIRROR_IMAGES:-0}" == "1" ]]; then
  docker pull docker.m.daocloud.io/temporalio/server:1.29.1
  docker pull docker.m.daocloud.io/library/postgres:16-alpine
  docker pull ghcr.m.daocloud.io/cloudnative-pg/postgresql:18.7-system-trixie
fi

kubectl --kubeconfig "$KUBECONFIG" -n "$NAMESPACE" port-forward deployment/agui-harness-control 18000:8000 &
FORWARD_PID=$!
for _ in {1..30}; do
  if env -u ALL_PROXY -u all_proxy -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy curl -fsS --max-time 2 http://127.0.0.1:18000/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
env -u ALL_PROXY -u all_proxy -u HTTP_PROXY -u http_proxy -u HTTPS_PROXY -u https_proxy \
  AH_TEST_BASE_URL=http://127.0.0.1:18000 NAMESPACE="$NAMESPACE" \
  .venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v
