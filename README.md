# AG-UI Harness Server

FastAPI service that exposes Claude Code and Codex through one AG-UI-over-SSE API. It provides tenant-scoped threads and runs, persisted event replay, idempotent execution, and AG-UI interrupt/resume approvals. Real harness processes run in short-lived gVisor Pods and receive scoped LiteLLM virtual keys rather than upstream keys.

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
| `AH_APPROVAL_TTL_SECONDS` | `900` | Approval lifetime |
| `AH_RUN_TIMEOUT_SECONDS` | `3600` | Execution deadline |
| `AH_SSE_HEARTBEAT_SECONDS` | `15` | Transport-only heartbeat interval |
| `AH_PER_USER_ACTIVE_RUNS` | `2` | Active-run quota per user |
| `AH_LITELLM_BASE_URL` | `http://litellm:4000` | Credential broker and model gateway |
| `AH_LITELLM_MASTER_KEY` | required | Used only by the control plane |
| `AH_K8S_NAMESPACE` | `default` | Namespace for Runner resources |
| `AH_RUNNER_IMAGE` | `agui-harness-runner:local` | Runner image |
| `AH_PVC_PREFIX` | `ah` | Per-user PVC name prefix |
| `AH_ENGINE_MODELS` | `{"claude_code": [], "codex": []}` | Optional per-engine model allowlist |

The supplied `deploy/litellm-config.yaml` maps:
- `claude-default` to `deepseek/deepseek-chat` through Anthropic `/v1/messages`.
- `codex-default` to `openai/qwen-plus` through OpenAI Responses `/v1/responses`.

`DEEPSEEK_API_KEY` and `BAILIAN_API_KEY` belong only in LiteLLM's environment. They must not be placed in Runner Pod specifications.

## Run the control plane

Use exactly one Uvicorn worker. In-memory execution-session ownership and the process-local start lock are not safe to share across workers or replicas.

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

## Security and lifecycle

- Every thread, event, workspace, approval, and execution lookup is authorized against the configured user header. Do not expose this header directly to untrusted clients without a trusted identity gateway.
- Arbitrary cwd, MCP, model, network, and sandbox configuration is not accepted through `forwardedProps`.
- Runner Pods have no ServiceAccount token, use a read-only root filesystem, drop all capabilities, use seccomp and resource limits, and mount only the user's PVC.
- NetworkPolicies default to deny. Runner traffic is limited to the control plane, LiteLLM, and DNS. Control-plane API egress is limited to private CIDRs on the Kubernetes API ports.
- Upstream keys remain in LiteLLM. Run-scoped virtual keys and Runner tokens are not persisted in SQLite, events, or application logs.
- A repeated `runId` with the same canonical request hash replays stored events; a different body is rejected. Open interrupts block ordinary new prompts and must all be resolved in one resume.

## kind + gVisor verification

Prepare offline image assets and build both images:

```bash
.venv/bin/python scripts/prepare-build-assets.py
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/runner.Dockerfile -t agui-harness-runner:local .
```

Run the complete kind test:

```bash
scripts/kind_e2e.sh
```

The script installs runsc, its containerd shim, and `gvisor-bin`, creates the cluster, loads images, waits for control-plane and mock-upstream readiness, verifies actual Runner-to-LiteLLM connectivity, and runs approval flows for both engines.

Useful options:

```bash
# Reuse prebuilt images and a cached tarball; preserve the cluster and namespace.
KEEP_KIND=1 SKIP_IMAGE_BUILD=1 \
GVISOR_TARBALL="$HOME/Downloads/gvisor-aarch64.tar.zstd" \
  scripts/kind_e2e.sh
```

`GVISOR_URL` can override the download location. `KEEP_KIND=1` preserves the cluster, namespace, kubeconfig, and runtime assets for debugging. Otherwise all are deleted on exit.

Verified in this worktree:
- 190 fake-driven tests passed.
- The clean kind + gVisor smoke passed for both `claude_code` and `codex`, including approval resume, and passed again after review fixes.
- Claude live smoke returned `{"engine": "claude_code", "threadId": "live-54bea2b2-b2ed-40a7-9f4e-9c5857a4a240", "status": "ok"}`.
- Codex live smoke returned `{"engine": "codex", "threadId": "live-ba1fb0b2-97f0-4532-8fb7-7c159f0edb8b", "status": "ok"}`.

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

Live verification used the existing Claude Code-compatible `ANTHROPIC_AUTH_TOKEN` configuration and the Ark `kimi-k3-1-pro-261024` model through a real LiteLLM proxy and temporary PostgreSQL instance. It validates real upstream streaming and tool/approval compatibility; it is not a DeepSeek or Bailian-specific certification. No credential values are stored in this repository.

## Recovery semantics

- Startup runs database migration before reconciliation.
- Queued/running work from a previous control-plane process is failed with `EXECUTION_LOST`; it is never automatically replayed.
- Open interrupts from a previous process are invalidated. Execution after an approval decision is not assumed to have succeeded.
- Pod loss and approval-time process loss are not recoverable. Such requests return execution-lost/unknown errors rather than reconstructing an approval snapshot.
- Completed runs and their event histories remain available for replay.
- Approval and execution deadlines clean up only the affected thread's session and lease.

## Tests and static checks

```bash
.venv/bin/python -m pytest tests/unit tests/contracts tests/integration -v
.venv/bin/python -m pytest tests/e2e/test_cluster_smoke.py -v  # requires the running kind cluster and AH_TEST_BASE_URL
.venv/bin/python -m ruff check src tests scripts
.venv/bin/python -m mypy src
```

Ruff and mypy currently report existing and newly identified style/typing debt; they are not claimed as passing. Real upstream compatibility must be established with the live smoke commands above before release.
