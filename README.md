# AGUI Harness Server

A scalable execution harness for AI agents with tenant isolation, approval workflows, and idempotent operations.

## Installation

1. Clone the repository and create a virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate  # Linux/macOS
.venv\Scripts\activate  # Windows
```

2. Install the package in development mode:

```bash
pip install -e ".[dev]"
```

## Configuration

All configuration is via environment variables with the `AH_` prefix:

| Variable | Default | Description |
|----------|---------|-------------|
| `AH_DATABASE_URL` | `sqlite+aiosqlite:///./harness.db` | Database connection string |
| `AH_USER_HEADER` | `X-User-ID` | HTTP header for user identification |
| `AH_APPROVAL_TTL_SECONDS` | `900` | How long approvals wait before expiring |
| `AH_RUN_TIMEOUT_SECONDS` | `3600` | Maximum run duration |
| `AH_PER_USER_ACTIVE_RUNS` | `2` | Concurrent runs per user limit |
| `AH_LITELLM_BASE_URL` | `http://litellm:4000` | LiteLLM endpoint for model access |
| `AH_LITELLM_MASTER_KEY` | (required) | Master key for LiteLLM credential issuing |
| `AH_K8S_NAMESPACE` | `default` | Kubernetes namespace for runner pods |
| `AH_RUNNER_IMAGE` | `agui-harness-runner:local` | Runner container image |

### Minimal Setup for Local Development

For development, you only need to set:

```bash
export AH_LITELLM_MASTER_KEY="development-key"
```

The rest can use defaults with the fake adapters.

## Running the Server (One Worker)

For development, run with a single Uvicorn worker:

```bash
uvicorn agui_harness.api.app:create_app --factory --reload --host 0.0.0.0 --port 8000
```

The `--reload` flag enables auto-reload on code changes.

For production, use multiple workers without `--reload`:

```bash
uvicorn agui_harness.api.app:create_app --factory --workers 4 --host 0.0.0.0 --port 8000
```

## API Examples

### Starting an AG-UI Run

```bash
curl -X POST http://localhost:8000/v1/agui/runs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: alice" \
  -d '{
    "threadId": "thread-1",
    "runId": "run-1",
    "messages": [{"id": "msg-1", "role": "user", "content": "List the files in the workspace"}],
    "forwardedProps": {"engine": "claude_code", "workspace": "default"}
  }'
```

This returns an SSE stream with events. Events will include:
- `RUN_STARTED` - Run initialization
- `TEXT_MESSAGE_CONTENT_DELTA` - Text output
- `TOOL_CALL_START` - Tool execution began
- `TOOL_CALL_END` - Tool execution finished
- `RUN_FINISHED` - Run completed

### Replaying Events

```bash
curl -N http://localhost:8000/v1/threads/thread-1/events/stream \
  -H "X-User-ID: alice"
```

You can also start from a specific sequence number using either:
- Query parameter: `?after=5`
- Header: `Last-Event-ID: 5`

### Resuming with Approvals

If a run is interrupted for approval:

```bash
curl -X POST http://localhost:8000/v1/agui/runs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: alice" \
  -d '{
    "threadId": "thread-1",
    "runId": "run-1-resume",
    "messages": [],
    "forwardedProps": {},
    "resume": [
      {
        "interrupt_id": "interrupt-1",
        "status": "resolved",
        "payload": {"approved": true}
      }
    ]
  }'
```

You must resolve ALL open interrupts on a thread for a resume to succeed.

### Canceling a Run

```bash
curl -X POST http://localhost:8000/v1/threads/thread-1/runs/run-1/cancel \
  -H "X-User-ID: alice"
```

## Security Boundaries

### Tenant Isolation

- **User Isolation**: All thread access requires the `X-User-ID` header. Users can never access another user's threads.
- **Workspace Isolation**: Each user has separate workspaces. PVCs are prefixed and isolated per user.
- **Database Isolation**: Queries always filter by user at the service layer.

### Approval Security

- **TTL Enforcement**: Approvals expire after `approval_ttl_seconds` (default 15 minutes).
- **Resolution Validation**: You can only approve/deny open interrupts. Already resolved interrupts cannot be changed.
- **All-or-Nothing Resume**: Partial resumes are rejected - you must resolve ALL open interrupts.

### Credential Security

- **No Secret Storage**: Runner tokens and API keys are never stored in the database.
- **Lease Revocation**: Credentials are revoked when a run completes or is canceled.
- **Scoped Credentials**: Each run gets a scoped LiteLLM virtual key, not the master key.

### Quota Enforcement

- `per_user_active_runs` limits concurrent runs per user (default 2).
- Prevents resource exhaustion by a single user.

## Fake Adapters in Testing

This project heavily uses fake adapters in tests before live models. Here's why:

### Benefits

1. **Speed**: Fake adapters don't make network calls or start containers, so tests run in seconds.
2. **Determinism**: Tests behave the same every time - no flakiness from network issues.
3. **Coverage**: Fakes let us test edge cases like approvals, timeouts, and recovery scenarios that are hard to trigger with real infrastructure.
4. **Cost**: No cloud spending from test runs.

### What the Fakes Cover

| Component | Fake | Purpose |
|-----------|------|---------|
| `FakeExecutionBackend` | `tests/conftest.py` | Simulates runner pods without Kubernetes |
| `FakeCredentialBroker` | `tests/conftest.py` | Issues virtual credentials without LiteLLM |
| `FakeKubernetesClient` | `src/agui_harness/testing/fakes.py` | Tracks pod/secret creation in memory |
| `FakeDriver` | `tests/factories.py` | Generates engine events without Claude/OpenAI |

### When to Use Real Infrastructure

- **Contract Tests**: Verify fakes match real backend behavior (in `tests/contracts/`).
- **End-to-End Smoke Tests**: Final validation before release (requires kind cluster).
- **Performance Testing**: Measure real latencies and throughput.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     FastAPI API                         │
│  /v1/agui/runs, /v1/threads/{thread_id}/events/stream  │
└────────────────────┬────────────────────────────────────┘
                     │
        ┌────────────┴────────────┐
        │                         │
┌───────▼──────────┐    ┌─────────▼──────────┐
│  RunService      │    │ ApprovalService    │
│  - Start prompts │    │ - Resume flows     │
│  - Event streams │    │ - Cancel runs      │
└───────┬──────────┘    └─────────┬──────────┘
        │                         │
        └──────────┬──────────────┘
                   │
    ┌──────────────┼──────────────┐
    │              │              │
┌───▼────┐   ┌─────▼──────┐   ┌──▼─────────────┐
│ SQLite │   │ Execution  │   │ Credentials    │
│ Store  │   │ Backend    │   │ Broker         │
└────────┘   └────────────┘   └────────────────┘
                   │
         ┌─────────┴──────────┐
         │                    │
    ┌────▼──────┐      ┌──────▼─────┐
    │  Fake    │      │ Kubernetes  │
    │ (tests)  │      │ (production)│
    └──────────┘      └────────────┘
```

## Testing

Run the complete test suite (unit, contracts, integration):

```bash
python -m pytest tests/unit tests/contracts tests/integration -v
```

Just unit tests:

```bash
python -m pytest tests/unit -v
```

## Idempotency Guarantees

- **Same Request Hash**: Retrying the exact same request on the same runId returns the same result without re-executing.
- **Event Sequences**: Event replay always returns the same sequence for the same thread.
- **Duplicate POSTs**: Safe - no duplicate execution.

## Restart Behavior

If the control plane restarts:
1. Active sessions are marked UNKNOWN - you can't resume them.
2. Open interrupts are invalidated - you need to start a new run.
3. Credential leases are revoked for in-flight runs.
4. Completed runs are preserved with full event history.
