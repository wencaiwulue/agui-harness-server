# AG-UI Harness Server

[English](README.md) | [简体中文](README.zh-CN.md)

FastAPI service that exposes Claude Code and Codex through one AG-UI-over-SSE API. It provides tenant-scoped threads and runs, persisted event history, idempotent execution, and AG-UI interrupt/resume approvals. Harness processes run in Temporal Workers; workspace tools run in on-demand gVisor Sandbox Pods. PostgreSQL owns durable recovery state, and LiteLLM alone holds upstream credentials.

## Requirements

- Python 3.11+
- Claude Agent SDK 0.2.182 (Claude Code bundled by that package)
- Codex CLI 0.144.1 (`codex app-server --stdio`)
- Docker and kind for cluster verification
- gVisor release 20261109.0 for the included kind configuration
- LiteLLM with a master key and authorized upstream credentials

Codex 0.144.1 requires a custom provider with `wire_api="responses"`; `wire_api="chat"` is rejected.

## Install and configure

```bash
python3.11 -m venv .venv
. .venv/bin/activate
pip install -e ".[dev]"
```

Configuration uses the `AH_` prefix:

| Variable | Default | Purpose |
|---|---|---|
| `AH_DATABASE_URL` | `sqlite+aiosqlite:///./harness.db` | SQLite state and event history |
| `AH_USER_HEADER` | `X-User-ID` | Tenant identity supplied by the trusted gateway |
| `AH_APPROVAL_TTL_SECONDS` | 900 | Approval lifetime |
| `AH_RUN_TIMEOUT_SECONDS` | 3600 | Execution deadline |
| `AH_SSE_HEARTBEAT_SECONDS` | 15 | Transport-only heartbeat interval |
| `AH_PER_USER_ACTIVE_RUNS` | 2 | Active-run quota per user |
| `AH_LITELLM_BASE_URL` | `http://litellm:4000` | Credential broker and model gateway |
| `AH_LITELLM_MASTER_KEY` | required | Used only by the control plane |
| `AH_K8S_NAMESPACE` | `default` | Namespace for Runner resources |
| `AH_SANDBOX_IMAGE` | `agui-harness-sandbox:local` | On-demand Sandbox image |
| `AH_PVC_PREFIX` | `ah` | Per-user PVC name prefix |
| `AH_ENGINE_MODELS` | `{"claude_code": [], "codex": []}` | Optional per-engine model allowlist |
| `AH_ALWAYS_ON_ENABLED` | `false` | Enable Temporal-based always-on mode |
| `AH_TEMPORAL_HOST` | `localhost:7233` | Temporal frontend host:port |
| `AH_TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `AH_TEMPORAL_TASK_QUEUE` | `agui-harness` | Temporal task queue |
| `AH_EMBEDDING_DIMENSIONS` | 1024 | Vector embedding dimensions for memory |
| `AH_WEBHOOK_SOURCES` | `{}` | Webhook source configuration (JSON object) |

The supplied `deploy/litellm-config.yaml` maps:
- `claude-default` to `deepseek/deepseek-chat` through Anthropic `/v1/messages`.
- `codex-default` to `openai/qwen-plus` through OpenAI Responses `/v1/responses`.

`DEEPSEEK_API_KEY` and `BAILIAN_API_KEY` belong only in LiteLLM's environment. They must not be placed in Runner Pod specifications.

## Run the control plane

The API process validates requests, commits inbox events, dispatches Temporal work, and replays SSE. Temporal Workers own Harness execution. Approval resume rehydrates durable state and fresh credentials, so it does not depend on the Worker that created the approval.

```bash
export AH_LITELLM_MASTER_KEY="development-key"
uvicorn agui_harness.api.app:create_app --factory --host 0.0.0.0 --port 8000 --workers 1
```

The fake adapters are selected only by tests or explicit dependency injection; normal application startup builds the real SQLite, LiteLLM, and Kubernetes adapters.

## AG-UI API

Start a prompt and select the engine per request:

```bash
curl -N http://localhost:8000/v1/agui/runs \
  -H 'Content-Type: application/json' \
  -H 'X-User-ID: alice' \
  -d '{
    "threadId": "thread-1",
    "runId": "run-1",
    "messages": [{"id": "m1", "role": "user", "content": "List workspace files"}],
    "forwardedProps": {"engine": "claude_code", "workspace": "default"}
  }'
```

Use `"engine": "codex"` for Codex. The stream uses AG-UI events such as `RUN_STARTED`, `TEXT_MESSAGE_CONTENT`, `TOOL_CALL_START`, `TOOL_CALL_RESULT`, and `RUN_FINISHED`.

Resolve every open interrupt in a new Run. The external field is `interruptId`:

```bash
curl -N http://localhost:8000/v1/agui/runs \
  -H 'Content-Type: application/json' \
  -H 'X-User-ID: alice' \
  -d '{
    "threadId": "thread-1",
    "runId": "run-2",
    "messages": [],
    "forwardedProps": {},
    "resume": [{
      "interruptId": "interrupt-1",
      "status": "resolved",
      "payload": {"approved": true}
    }]
  }'
```

Replay without starting work, using either `after` or `Last-Event-ID`:

```bash
curl -N 'http://localhost:8000/v1/threads/thread-1/events/stream?after=5' \
  -H 'X-User-ID: alice'
```

Cancel an active Run:

```bash
curl -X POST http://localhost:8000/v1/threads/thread-1/runs/run-1/cancel \
  -H 'X-User-ID: alice'
```

## Helm deployment

A maintainable Chart is available at [`charts/agui-harness-server`](charts/agui-harness-server/README.md). It supports single-replica SQLite mode, optional Temporal/CNPG HA, private registries and a domestic mirror profile.

### Published GHCR images

| Component | Image |
|---|---|
| Control plane API | `ghcr.io/wencaiwulue/harness-server-control` |
| Temporal Worker and Harness | `ghcr.io/wencaiwulue/harness-server-harness` |
| On-demand gVisor Sandbox | `ghcr.io/wencaiwulue/harness-server-sandbox` |

All images support `linux/amd64` and `linux/arm64`. Stable version tags publish both `0.1.0`-style and `v0.1.0`-style tags and move `latest`; prereleases do not move `latest`. Pin an explicit version for production rather than relying on `latest`.

After the workflow reaches the default branch, maintainers can backfill the existing release without moving its tag:

```bash
gh workflow run docker-publish.yml --repo wencaiwulue/harness-server -f tag=v0.0.1
```

New GHCR packages are private by default. After the first successful publish, maintainers must open each package's **Package settings** and set visibility to **Public**, as approved for this project. GitHub states that a public package cannot be switched back to private. Anonymous pulls are supported only after this one-time visibility change.

```bash
helm repo add temporal https://go.temporal.io/helm-charts --force-update
helm repo update temporal
helm dependency build charts/agui-harness-server

# Default: AH_ALWAYS_ON_ENABLED=false
helm install agui charts/agui-harness-server -n agui --create-namespace

# Optional HA profile
helm install agui charts/agui-harness-server -n agui \
  -f charts/agui-harness-server/values-ha.yaml

# Optional domestic mirrors for public dependencies
helm install agui charts/agui-harness-server -n agui \
  -f charts/agui-harness-server/values-ha.yaml \
  -f charts/agui-harness-server/values-china.yaml
```

Create the LiteLLM/database Secrets described in the Chart README before installation. gVisor, LiteLLM and (for HA) the CloudNativePG operator remain prerequisites. Control-plane, Runner, bootstrap, CNPG and Temporal images are independently configurable; registry credentials use `imagePullSecrets` rather than values containing passwords.

## High-Availability (HA) Deployment

This section describes the production HA deployment using Temporal for workflow orchestration and CloudNativePG for PostgreSQL with synchronous replication.

### HA Guarantees

- **RTO ≤ 60s**: Recovery Time Objective - system recovers from worker/pod failure within 60 seconds
- **RPO = 0**: Recovery Point Objective - no data loss when a synchronous replica is healthy
- **EXECUTION_UNKNOWN Semantics**: When execution outcome is uncertain, system returns EXECUTION_UNKNOWN rather than auto-replaying with uncertain effects

### Installation Order

1. Install CloudNativePG operator
2. Deploy PostgreSQL cluster with synchronous replication
3. Install Temporal operator or Helm chart
4. Deploy Temporal cluster configured with PostgreSQL persistence
5. Create required secrets
6. Deploy AG UI harness worker and control plane

### Step-by-Step Installation

#### 1. Create Required Secrets

```bash
# PostgreSQL credentials (for AG UI and Temporal)
kubectl create secret generic agui-postgres-credentials \
  --from-literal=username=agui \
  --from-literal=password=change-me-please \
  --from-literal=database-url='postgresql+psycopg://agui:change-me-please@agui-postgres-rw:5432/agui_harness?sslmode=require'

# CNPG superuser (separate from the application owner)
kubectl create secret generic agui-postgres-superuser \
  --from-literal=username=postgres \
  --from-literal=password=change-me-please

# LiteLLM master key
kubectl create secret generic agui-litellm-credentials \
  --from-literal=master-key=change-me-too
```

#### 2. Deploy CloudNativePG Cluster

```bash
# Install CloudNativePG operator first
kubectl apply --server-side --force-conflicts -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.2.yaml

# Wait for operator to be ready
kubectl wait --for=condition=available --timeout=120s deployment/cnpg-controller-manager -n cnpg-system

# Deploy the AG UI PostgreSQL cluster
kubectl apply -f deploy/cloudnativepg.yaml

# Wait for cluster to be ready
kubectl wait --for=condition=ready --timeout=300s cluster/agui-postgres
```

**TLS & Infrastructure Encryption Assumptions**:
- CloudNativePG enables TLS by default for client-server communication within the cluster
- PostgreSQL uses certificate authentication between primary and replicas
- Secrets are protected by Kubernetes RBAC
- Data-at-rest encryption depends on the underlying storage class (configure separately)
- All inter-service communication within the cluster uses NetworkPolicy restrictions

**Synchronous Replication**:
- `method: any` - A transaction is considered committed if it's written to the primary and at least one replica
- `number: 1` - Wait for one synchronous replica
- `dataDurability: required` - Pauses writes if no synchronous replica is available

#### 3. Deploy Temporal

Option A: Use the provided render script to generate from Helm chart:

```bash
cd deploy
./render-temporal.sh
kubectl apply -f temporal.yaml
```

Option B: Use Helm directly:

```bash
helm repo add temporal https://go.temporal.io/helm-charts
helm repo update
helm install temporal temporal/temporal \
  --version 0.41.0 \
  --values deploy/temporal-values.yaml \
  --namespace default
```

**Temporal Configuration**:
- Temporal server 1.29.1
- Frontend, History, Matching, and Worker services each with 2+ replicas
- Pod anti-affinity configured for availability across nodes
- Web UI disabled (not required for production)
- Uses external PostgreSQL (CNPG) for default and visibility stores
- Schema management jobs run automatically

#### 4. Deploy AG UI Harness HA Mode

The HA deployment is automatically included in `deploy/temporal.yaml` by the render script, which appends `deploy/agui-ha.yaml` to the Helm output:

```bash
# Verify dry-run first
kubectl apply --dry-run=client -f deploy/temporal.yaml

# Apply the full deployment
kubectl apply -f deploy/temporal.yaml
```

This deploys:
- `agui-harness-worker` (2 replicas): Temporal worker that executes workflows and activities
- `agui-harness-control` (2 replicas): API control plane that accepts requests and dispatches to Temporal

Both deployments use pod anti-affinity to ensure replicas are scheduled on different nodes.

### SQLite to PostgreSQL Migration

To migrate from an existing SQLite database to PostgreSQL:

```bash
# Create the migration script if needed
.venv/bin/python scripts/migrate_sqlite_to_postgres.py \
  --sqlite-path ./harness.db \
  --postgres-url "postgresql+psycopg://agui:password@agui-postgres-rw:5432/agui_harness"
```

**Verify Migration**:

```sql
-- After migration, verify counts and max sequence numbers
SELECT
  (SELECT COUNT(*) FROM threads) as thread_count,
  (SELECT COUNT(*) FROM runs) as run_count,
  (SELECT COUNT(*) FROM events) as event_count,
  (SELECT COUNT(*) FROM interrupts) as interrupt_count,
  (SELECT COUNT(*) FROM execution_sessions) as session_count,
  (SELECT COUNT(*) FROM credential_leases) as lease_count,
  (SELECT MAX(seq) FROM events) as max_event_seq;
```

### Feature Flags

- `AH_ALWAYS_ON_ENABLED=true`: Enables the Temporal-based always-on HA mode
  - When enabled, workflows handle execution rather than the in-memory driver
  - When disabled, falls back to the original single-node behavior

### Webhook Source Configuration

Webhook ingest uses source + source_event_id uniqueness for idempotency. Configure webhook sources via `AH_WEBHOOK_SOURCES` (JSON object):

```json
{
  "my_source": {
    "token_hash": "sha256_hex_of_bearer_token",
    "user_id": "user_id_to_associate_with_webhooks",
    "thread_id": "thread_id_to_use_for_webhook_initiated_runs"
  }
}
```

Configure the webhook sender to include:
- `source`: Identifier for the sending system (must match a key in `AH_WEBHOOK_SOURCES`, e.g., "github", "slack", "cron")
- `source_event_id`: Deterministic, unique ID for the event (e.g., GitHub delivery GUID, cron timestamp)

**Never store raw bearer tokens in configuration** — only store SHA-256 hex hashes of tokens. Use `agui_harness.store.webhook_sources.token_hash()` to generate a valid hash:

```python
from agui_harness.store.webhook_sources import token_hash
print(token_hash("my_actual_bearer_token"))
```

### Follow-up & Cron Behavior

- **Follow-up Timers**: Use HTTP API with `event_type="followup"` and `run_at="2026-11-20T03:00:00Z"` (UTC only, must be future)
- **Cron Schedules**: Use the CronWorkflow that publishes inbox events at 03:00 UTC daily
- **Daily Memory Curation**: Runs automatically at 03:00 UTC for users with existing threads or memory documents

### Memory Model

- Embedding dimensions: 1024 (configurable via `AH_EMBEDDING_DIMENSIONS`)
- Daily curation at 03:00 UTC
- Memory documents are stored in PostgreSQL with pgvector for similarity search
- Curation workflow consolidates recent messages without losing historical context

## HA Smoke Test

The `ha_smoke.py` script provides fault-injection testing for the HA deployment.

### Running HA Smoke Tests

```bash
# Environment configuration
export AH_TEST_BASE_URL="http://localhost:8000"
export AH_TEST_NAMESPACE="default"
export AH_TEST_RECOVERY_TIMEOUT="60"

# Basic run (requires running cluster)
.venv/bin/python scripts/ha_smoke.py

# With CNPG failover test
.venv/bin/python scripts/ha_smoke.py --cnpg-failover

# Run only specific scenarios
.venv/bin/python scripts/ha_smoke.py --scenario timer --scenario loss
```

### Scenarios

1. **Timer/event recovery after worker deletion**:
   - Start a normal run and schedule a followup timer
   - Delete ALL agui-harness-worker pods before the followup fires
   - Reconnect and poll until the followup finishes within 60s
   - Assert exactly one RUN_STARTED/execution for that followup
   - Verify successful outcome (no duplicate executions)

2. **Active RUN_STARTED worker loss**:
   - Start a fresh AG UI run
   - Delete ALL workers exactly when RUN_STARTED is observed
   - Require terminal RUN_ERROR with error_code EXECUTION_UNKNOWN within 60s
   - Success outcome, replay, missing deletion, timeout, or duplicate RUN_STARTED fails the test
   - EXECUTION_UNKNOWN means the system cannot confirm whether execution happened or not, and will NOT auto-replay

3. **CNPG primary failover** (Optional):
   - First commit a fact (create a thread/run with events)
   - Trigger failover (promote replica or delete primary)
   - Wait for both instances to be ready
   - Verify the committed event is still replayable (RPO=0 verification)
   - When disabled, marked as skipped with clear note in results
   - RPO=0 means NO data loss - everything committed before failover must be visible after

### JSON Output

The script outputs a JSON summary with:
- Overall pass/fail status
- Per-scenario results
- Timing information
- Recovery details (no secrets included)

## Security and lifecycle

- Every thread, event, workspace, approval, and execution lookup is authorized against the configured user header. Do not expose this header directly to untrusted clients without a trusted identity gateway.
- Arbitrary cwd, MCP, model, network, and sandbox configuration is not accepted through `forwardedProps`.
- Sandbox Pods have no ServiceAccount token, use a read-only root filesystem, drop all capabilities, use seccomp and resource limits, and mount only the user's PVC.
- NetworkPolicies default to deny. Sandbox ingress is limited to Temporal Worker Pods, and Sandbox Pods receive no upstream credentials or default upstream network access.
- Upstream keys remain in LiteLLM. Scoped Virtual Keys are issued only to the Harness; upstream keys, Virtual Keys, runner tokens and ServiceAccount tokens never enter Sandbox Pods. Credentials are not written to Temporal payloads, AG-UI events, PostgreSQL plaintext fields, or application logs.
- A repeated `runId` with the same canonical request hash replays stored events; a different body is rejected. Open interrupts block ordinary new prompts and must all be resolved in one resume.

## kind + gVisor verification

Prepare offline Python assets and build the three images:

```bash
.venv/bin/python scripts/prepare-build-assets.py
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/harness.Dockerfile -t agui-harness-harness:local .
docker build -f deploy/sandbox.Dockerfile -t agui-harness-sandbox:local .
```

Run the complete kind test:

```bash
scripts/helm_e2e.sh
```

The script installs runsc, its containerd shim, and `gvisor-bin`, creates the cluster, loads images, and waits for PostgreSQL, Temporal, the API, Workers, LiteLLM, and the mock upstream. For both Claude and Codex, the E2E test reaches an approval, replaces the Worker, resumes through the replacement, and verifies the gVisor Sandbox credential and network boundary.

Useful options:

```bash
# Reuse prebuilt images and a cached tarball; preserve the cluster and namespace.
KEEP_KIND=1 SKIP_IMAGE_BUILD=1 \
GVISOR_TARBALL="$HOME/Downloads/gvisor-aarch64.tar.zst" \
  scripts/helm_e2e.sh
```

`GVISOR_URL` can override the download location. `KEEP_KIND=1` preserves the cluster, namespace, kubeconfig, and runtime assets for debugging. Otherwise all are deleted on exit. For networks where kind nodes cannot resolve public registries, `E2E_MIRROR=1` pulls mirrored dependencies on the host and preloads them; `CNPG_IMAGE`, `NPM_REGISTRY`, and the image build variables provide explicit overrides.

## Live upstream smoke

Live verification requires a running LiteLLM with authorized Bailian/DeepSeek routes, the control plane, and a host-visible path into the target user's PVC. It sends real model requests and creates a file after approval.

```bash
.venv/bin/python scripts/live_smoke.py \
  --engine claude_code \
  --model claude-default \
  --base-url http://localhost:8000 \
  --user-id live-test \
  --workspace default \
  --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt

.venv/bin/python scripts/live_smoke.py \
  --engine codex \
  --model codex-default \
  --base-url http://localhost:8000 \
  --user-id live-test \
  --workspace default \
  --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt
```

A passing run prints `{"engine": "...", "threadId": "...", "status": "ok"}`, verifies the tool result and event replay, checks that the file contains exactly `ok`, and removes the file.

Cluster verification uses the mock upstream and does not establish real upstream compatibility. Run the live smoke for each engine with authorized routes before claiming provider compatibility. No credential values are stored in this repository.

## Recovery semantics

- PostgreSQL atomically commits the native session reference, ToolCall, open approval, public events, and `INTERRUPTED` state before the Harness closes and its credential lease is revoked.
- Any replacement Worker can rehydrate the Session, issue fresh scoped credentials, execute approved tools idempotently, commit their results, and start a new native continuation without the old SDK Future or process-local driver.
- A committed tool result is reused without re-execution. A mutating ToolCall whose dispatch outcome is unknown returns `EXECUTION_UNKNOWN` and is never automatically replayed.
- Active Turns without a durable native checkpoint fail safely instead of guessing whether side effects occurred.
- Completed Runs and their event histories remain replayable. Workflow history continuation carries only stable IDs, generation, and pending interrupt IDs, not transcripts or credentials.
- Approval and execution deadlines clean up only the affected thread's session and lease.

## Tests and static checks

```bash
.venv/bin/python -m pytest tests/unit tests/contracts tests/integration -v
.venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v  # requires the running kind cluster and AH_TEST_BASE_URL
.venv/bin/python -m ruff check src tests scripts
.venv/bin/python -m mypy src
```

### Static HA Tests

The HA deployment static tests verify manifest configuration without requiring a live cluster:

```bash
# Run HA-specific tests
.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v

# Run all tests except e2e
.venv/bin/python -m pytest -q -k "not e2e"
```

These verify:
- Temporal uses official Helm chart pattern, not auto-setup
- All Temporal components have 2+ replicas with pod anti-affinity
- CNPG has synchronous replication correctly configured
- NetworkPolicies maintain default-deny posture
- All secrets are referenced, not inlined
- agui-harness-worker and control-plane have correct configuration

Run Ruff and mypy before submitting changes. Real upstream compatibility must be established separately with the live smoke commands above; fake-driven and mock-upstream cluster tests are not a substitute.
