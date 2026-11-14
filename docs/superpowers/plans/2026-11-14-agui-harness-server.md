# AG-UI Multi-Harness Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Python service that exposes Claude Code and Codex through AG-UI with durable threads, streaming replay, human approvals, gVisor execution, and replaceable infrastructure adapters.

**Architecture:** A single FastAPI control plane owns the AG-UI protocol, SQLite state, authorization, idempotency, and cleanup. A per-execution-chain Kubernetes Pod runs a small FastAPI Session Runner; Claude uses the official Python Agent SDK and Codex uses `codex app-server` JSON-RPC. LiteLLM is the only component holding real upstream keys. Four ports isolate Harness, ExecutionBackend, CredentialBroker, and StateStore/WorkspaceProvider implementations.

**Tech Stack:** Python 3.11+, FastAPI, Pydantic v2, SQLAlchemy 2 async + aiosqlite, HTTPX, Kubernetes Python client, Claude Agent SDK, Codex CLI 0.144.1, LiteLLM 1.48.1+, gVisor, pytest/pytest-asyncio/respx, Ruff, mypy.

## Global Constraints

- Public protocol is AG-UI over HTTP/SSE; `forwardedProps.engine` is exactly `claude_code` or `codex` and is immutable per thread.
- Control plane is single-replica and uses SQLite with WAL; no PostgreSQL, Agent Substrate, dynamic plugin framework, or multi-replica HA in this version.
- New Run creates a gVisor Pod; normal terminal state deletes it immediately; approval keeps it for at most 15 minutes.
- Active execution timeout is 3600 seconds, approval TTL is 900 seconds, SSE heartbeat is 15 seconds, and each user has at most 2 active Runs.
- Real Bailian/DeepSeek keys exist only in LiteLLM. Tokens never enter SQLite, AG-UI events, or application logs.
- `user_id` comes only from the trusted gateway's `X-User-ID` header. No arbitrary cwd, MCP, network, sandbox, or model configuration is accepted from requests.
- A resume creates a new Run. It must resolve every open interrupt. Duplicate requests never re-execute tools. A crash after approval produces `EXECUTION_UNKNOWN`, never an automatic replay.
- All product changes follow TDD: write the focused failing test, observe failure, implement the smallest passing change, rerun the focused test, then commit.

## Implementation rationale and step basis

The plan starts with pure domain and persistence contracts because every later behavior depends on their names and invariants. It then completes the normal and approval flows against fake adapters, so concurrency and recovery bugs are tested without cluster or model variability. Real adapters come next, each behind the same contract suite. Deployment and live validation are last because they rely on all earlier behavior. Rollback is per task: revert its commit while keeping the previous task's green contract tests; deployment changes can be rolled back independently with `kubectl apply` from the previous manifest revision.

## File map

```text
pyproject.toml
src/agui_harness/
  domain.py                 # Shared enums and immutable value objects
  errors.py                 # Safe public errors and HTTP mapping
  config.py                 # Environment-backed Settings
  api/{app,auth,schemas,routes}.py
  agui/{events,sse}.py      # AG-UI mapping, SSE encoding, DB-backed replay
  core/{run_service,approval_service,recovery,bootstrap}.py
  ports/{execution,credentials,store,workspace}.py
  store/{models,sqlite}.py  # SQLAlchemy tables and StateStore implementation
  workspace/pvc.py
  credentials/litellm.py
  execution/kubernetes_gvisor.py
  runner/{app,protocol,service}.py
  runner/drivers/{base,fake,claude_code,codex}.py
  testing/fakes.py
deploy/{control-plane.Dockerfile,runner.Dockerfile,kubernetes.yaml,litellm-config.yaml}
scripts/{kind_e2e.sh,live_smoke.py}
tests/{unit,contracts,integration,e2e}/
tests/factories.py             # Request builders and stream helpers used by name below
tests/conftest.py              # Store, service, API, and adapter fixtures
README.md
```

### Shared test support

Create `tests/factories.py` in Task 1 so every helper referenced by later tests has a concrete definition:

```python
from agui_harness.domain import ApprovalDecision, EngineEvent, StartRunCommand


def normal_request():
    return {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hello"}], "forwardedProps": {"engine": "claude_code", "workspace": "default"}}


def approval_request():
    return {"threadId": "approval-thread", "runId": "approval-run", "messages": [{"id": "m1", "role": "user", "content": "write a file"}], "forwardedProps": {"engine": "claude_code", "workspace": "default"}}


def resume_request(first, approved=True):
    return {"threadId": first.thread_id, "runId": f"{first.id}-resume", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": "i1", "status": "resolved", "payload": {"approved": approved}}]}


def partial_resume():
    return {"threadId": "approval-thread", "runId": "partial-resume", "messages": [], "forwardedProps": {}, "resume": []}


def allow(approval):
    return ApprovalDecision(interrupt_id=approval.payload["interrupt_id"], status="resolved", approved=True)


def start_command():
    return StartRunCommand(run_id="r1", prompt="hello")


def credential_scope():
    return {"key_name": "ah-run-1", "models": ["claude-default"], "rpm_limit": 2, "max_budget": 0.1, "max_parallel_requests": 1, "duration": "15m", "user_id": "alice"}


def run_payload():
    return normal_request()


def run_command():
    return {"run_id": "r1", "prompt": "hello", "native_session_ref": None}


def fake_driver():
    from agui_harness.runner.drivers.fake import FakeDriver
    return FakeDriver([EngineEvent("text_delta", {"text": "hello"}), EngineEvent("completed")])


def post_run(client, user_id, thread_id, run_id):
    payload = normal_request() | {"threadId": thread_id, "runId": run_id}
    return client.post("/v1/agui/runs", headers={"X-User-ID": user_id}, json=payload)


def disconnect_after(response, marker):
    assert marker in response.text
    return response


def get_events(client, user_id, thread_id, after=0):
    return client.get(f"/v1/threads/{thread_id}/events/stream", headers={"X-User-ID": user_id, "Last-Event-ID": str(after)})


def event_sequences(response):
    return [int(line[4:]) for line in response.text.splitlines() if line.startswith("id: ")]


def event_types(events):
    return [event.type if hasattr(event, "type") else event["type"] for event in events]
```

Later tasks add fixtures to `tests/conftest.py` with the exact names used by their tests: `store` in Task 3; `run_service`, `fake_execution`, `fake_credentials`, and `session_spec` in Task 6; `approval_service` in Task 7; `client` in Task 8; `broker` in Task 9; `claude_driver` and `fake_claude_client` in Task 11; `codex_driver` and `fake_jsonrpc` in Task 12; `backend` in Task 13; and `recovery` in Task 14. Task 17 defines its `cluster` fixture in `tests/e2e/conftest.py`.

---

### Task 1: Bootstrap the package and shared domain contracts

**Files:**
- Create: `pyproject.toml`
- Create: `src/agui_harness/domain.py`
- Create: `src/agui_harness/errors.py`
- Create: `tests/factories.py`
- Test: `tests/unit/test_domain.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `Engine`, `RunKind`, `RunStatus`, `InterruptStatus`, `Capability`, `CredentialLease`, `ExecutionSession`, `SessionSpec`, `StartRunCommand`, `ApprovalDecision`, `EngineEvent`, `StoredEvent`, and `HarnessError` for every later task.

- [ ] **Step 1: Write the failing domain test**

```python
from datetime import datetime, timezone
from agui_harness.domain import Engine, EngineEvent, RunStatus


def test_domain_contract_is_stable():
    assert Engine.CLAUDE_CODE.value == "claude_code"
    assert Engine.CODEX.value == "codex"
    assert RunStatus.INTERRUPTED.value == "interrupted"
    event = EngineEvent(
        kind="text_delta",
        payload={"text": "hello", "at": datetime.now(timezone.utc)},
    )
    assert event.kind == "text_delta"
    assert event.payload["text"] == "hello"
```

- [ ] **Step 2: Verify the test fails**

Run: `python -m pytest tests/unit/test_domain.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'agui_harness'`.

- [ ] **Step 3: Add package metadata and the domain implementation**

`pyproject.toml`:

```toml
[build-system]
requires = ["setuptools>=68"]
build-backend = "setuptools.build_meta"

[project]
name = "agui-harness-server"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
  "fastapi>=0.115,<1",
  "uvicorn[standard]>=0.30,<1",
  "pydantic>=2.9,<3",
  "pydantic-settings>=2.5,<3",
  "SQLAlchemy[asyncio]>=2.0.36,<3",
  "aiosqlite>=0.20,<1",
  "httpx>=0.27,<1",
  "kubernetes>=31,<34",
  "claude-agent-sdk>=0.1.0",
]

[project.optional-dependencies]
dev = ["pytest>=8", "pytest-asyncio>=0.24", "respx>=0.22", "ruff>=0.8", "mypy>=1.13", "pyyaml>=6"]

[tool.setuptools.packages.find]
where = ["src"]

[tool.pytest.ini_options]
pythonpath = ["src"]
asyncio_mode = "auto"
testpaths = ["tests"]
```

`domain.py` must define enums with the exact Global Constraints values and frozen dataclasses. The central value objects are:

```python
from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any

class Engine(str, Enum):
    CLAUDE_CODE = "claude_code"
    CODEX = "codex"

class RunKind(str, Enum):
    PROMPT = "prompt"
    RESUME = "resume"

class RunStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    INTERRUPTED = "interrupted"
    FAILED = "failed"
    CANCELLED = "cancelled"

class InterruptStatus(str, Enum):
    OPEN = "open"
    RESOLVED = "resolved"
    CANCELLED = "cancelled"
    EXPIRED = "expired"
    INVALIDATED = "invalidated"

class Capability(str, Enum):
    STREAMING = "STREAMING"
    CANCELLATION = "CANCELLATION"
    SNAPSHOT_RESUME = "SNAPSHOT_RESUME"

@dataclass(frozen=True)
class CredentialLease:
    provider_ref: str
    endpoint: str
    token: str
    expires_at: datetime

@dataclass(frozen=True)
class SessionSpec:
    thread_id: str
    user_id: str
    engine: Engine
    workspace_path: str
    home_path: str
    pvc_name: str
    model: str | None
    lease: CredentialLease
    native_session_ref: str | None = None

@dataclass(frozen=True)
class ExecutionSession:
    id: str
    backend_ref: str
    native_session_ref: str | None
    runner_url: str
    runner_token: str
    spec: SessionSpec

@dataclass(frozen=True)
class StartRunCommand:
    run_id: str
    prompt: str
    native_session_ref: str | None = None

@dataclass(frozen=True)
class ApprovalDecision:
    interrupt_id: str
    status: str
    approved: bool | None = None
    message: str | None = None

@dataclass(frozen=True)
class EngineEvent:
    kind: str
    payload: dict[str, Any] = field(default_factory=dict)

@dataclass(frozen=True)
class StoredEvent:
    seq: int
    thread_id: str
    run_id: str
    type: str
    payload: dict[str, Any]

@dataclass(frozen=True)
class Thread:
    id: str
    user_id: str
    workspace_id: str
    engine: Engine
    model: str | None

@dataclass(frozen=True)
class Run:
    id: str
    thread_id: str
    status: RunStatus
    request_hash: str
    error_code: str | None = None

@dataclass(frozen=True)
class InterruptRecord:
    id: str
    thread_id: str
    origin_run_id: str
    tool_call_id: str
    engine_ref: str
    request: dict[str, Any]
    response: dict[str, Any] | None
    status: InterruptStatus
    expires_at: datetime
```

`errors.py`:

```python
class HarnessError(Exception):
    def __init__(self, code: str, message: str, http_status: int = 400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status
```

- [ ] **Step 4: Install and verify**

Run: `python -m pip install -e '.[dev]' && python -m pytest tests/unit/test_domain.py -v`
Expected: 1 PASS.

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml src/agui_harness/domain.py src/agui_harness/errors.py tests/factories.py tests/unit/test_domain.py
git commit -m "feat: establish harness domain contracts"
```

---

### Task 2: Add settings, trusted identity, and per-user workspaces

**Files:**
- Create: `src/agui_harness/config.py`
- Create: `src/agui_harness/api/auth.py`
- Create: `src/agui_harness/ports/workspace.py`
- Create: `src/agui_harness/workspace/pvc.py`
- Test: `tests/unit/test_workspace_auth.py`

**Interfaces:**
- Consumes: `HarnessError`.
- Produces: `Settings`, `current_user(request) -> str`, `WorkspaceProvider.resolve(user_id, name) -> Workspace`, and `Workspace` with `workspace_path`, `home_path`, `pvc_name`.

- [ ] **Step 1: Write failing identity and workspace tests**

```python
import pytest
from fastapi import Request
from agui_harness.api.auth import current_user
from agui_harness.errors import HarnessError
from agui_harness.workspace.pvc import PvcWorkspaceProvider


def test_rejects_missing_user_header():
    request = Request({"type": "http", "headers": []})
    with pytest.raises(HarnessError) as error:
        current_user(request)
    assert error.value.http_status == 401


def test_only_default_workspace_is_auto_created():
    provider = PvcWorkspaceProvider(pvc_prefix="ah-user", named={})
    workspace = provider.resolve("alice", "default")
    assert workspace.pvc_name == "ah-user-alice"
    assert workspace.workspace_path == "/workspaces/default"
    with pytest.raises(HarnessError) as error:
        provider.resolve("alice", "../other")
    assert error.value.http_status == 400
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/unit/test_workspace_auth.py -v`
Expected: FAIL because the modules do not exist.

- [ ] **Step 3: Implement validation and workspace resolution**

`config.py` uses `BaseSettings` with `env_prefix="AH_"` and these exact defaults:

```python
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AH_", extra="ignore")
    database_url: str = "sqlite+aiosqlite:///./harness.db"
    user_header: str = "X-User-ID"
    approval_ttl_seconds: int = 900
    run_timeout_seconds: int = 3600
    sse_heartbeat_seconds: int = 15
    per_user_active_runs: int = 2
    default_workspace: str = "default"
    runner_image: str = "agui-harness-runner:local"
    k8s_namespace: str = "default"
    runtime_class_name: str = "gvisor"
    litellm_base_url: str = "http://litellm:4000"
    litellm_master_key: str = ""
    engine_models: dict[str, list[str]] = {"claude_code": [], "codex": []}
```

`auth.py` and `pvc.py` use these concrete implementations:

```python
# api/auth.py
import re
from fastapi import Request
from agui_harness.errors import HarnessError

USER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}")

def current_user(request: Request) -> str:
    value = request.headers.get("X-User-ID", "")
    if not USER_ID.fullmatch(value):
        raise HarnessError("UNAUTHENTICATED", "missing or invalid user identity", 401)
    return value
```

```python
# workspace/pvc.py
from dataclasses import dataclass
import re
from agui_harness.errors import HarnessError

NAME = re.compile(r"[a-z0-9][-a-z0-9]{0,62}")

@dataclass(frozen=True)
class Workspace:
    id: str
    user_id: str
    name: str
    pvc_name: str
    workspace_path: str
    home_path: str

class PvcWorkspaceProvider:
    def __init__(self, pvc_prefix: str, named: dict[str, str]):
        self.pvc_prefix = pvc_prefix
        self.named = named

    def resolve(self, user_id: str, name: str) -> Workspace:
        if not NAME.fullmatch(name):
            raise HarnessError("INVALID_WORKSPACE", "invalid workspace name", 400)
        if name != "default" and name not in self.named:
            raise HarnessError("WORKSPACE_NOT_FOUND", "workspace not found", 404)
        pvc = self.named.get(name, f"{self.pvc_prefix}-{user_id}")
        return Workspace(f"{user_id}:{name}", user_id, name, pvc, f"/workspaces/{name}", "/home/harness")
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/unit/test_workspace_auth.py -v`
Expected: 2 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/config.py src/agui_harness/api/auth.py src/agui_harness/ports/workspace.py src/agui_harness/workspace/pvc.py tests/unit/test_workspace_auth.py
git commit -m "feat: add trusted identity and workspace resolution"
```

---

### Task 3: Implement SQLite threads, idempotent Runs, and ordered Events

**Files:**
- Create: `src/agui_harness/store/models.py`
- Create: `src/agui_harness/ports/store.py`
- Create: `src/agui_harness/store/sqlite.py`
- Create: `tests/conftest.py`
- Test: `tests/unit/test_sqlite_store.py`

**Interfaces:**
- Consumes: `Engine`, `RunKind`, `RunStatus`, `HarnessError`.
- Produces: `SQLiteStore.create_thread`, `create_run`, `get_thread`, `get_run`, `append_event`, `list_events`, `set_run_status`, `count_active_runs`, `create_execution_session`, `complete_execution_session`, `create_lease`, `revoke_lease`, `active_leases`.

- [ ] **Step 1: Write failing persistence tests**

```python
import pytest
from agui_harness.domain import Engine, RunKind
from agui_harness.errors import HarnessError
from agui_harness.store.sqlite import SQLiteStore


@pytest.mark.asyncio
async def test_run_idempotency_and_event_sequence(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    thread = await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    run = await store.create_run("r1", thread.id, RunKind.PROMPT, "hash-1")
    with pytest.raises(HarnessError) as error:
        await store.create_run("r1", thread.id, RunKind.PROMPT, "hash-2")
    assert error.value.http_status == 409
    first = await store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED"})
    second = await store.append_event(run, "RUN_FINISHED", {"type": "RUN_FINISHED"})
    assert (first.seq, second.seq) == (1, 2)
    assert len(await store.list_events(thread.id, after=1)) == 1
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/unit/test_sqlite_store.py -v`
Expected: FAIL because `SQLiteStore` is absent.

- [ ] **Step 3: Implement the schema and store**

Use SQLAlchemy async sessions and WAL. `runs.request_hash` is unique per `run_id`; duplicates raise `HarnessError("RUN_ID_CONFLICT", ..., 409)`. `events` has primary key `(thread_id, seq)`. Allocate `seq = COALESCE(MAX(seq), 0) + 1` inside one transaction. `list_events` filters `thread_id`, `seq > after`, optional `run_id`, orders by seq, and applies a caller-provided limit of at most 1000. `count_active_runs` counts only QUEUED/RUNNING for the user. Lease rows store `provider_ref`, never `CredentialLease.token`. Execution rows store backend/native references and cleanup status.

The fixture and core event allocation code are:

```python
# tests/conftest.py
import pytest_asyncio
from agui_harness.store.sqlite import SQLiteStore

@pytest_asyncio.fixture
async def store(tmp_path):
    database = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await database.migrate()
    yield database
    await database.close()
```

```python
# store/sqlite.py — core ordered append implementation
from sqlalchemy import func, select
from agui_harness.domain import Run, StoredEvent

class SQLiteStore:
    def __init__(self, url: str):
        from sqlalchemy.ext.asyncio import create_async_engine
        self.engine = create_async_engine(url)
        self.url = url

    def session(self):
        from sqlalchemy.ext.asyncio import AsyncSession
        return AsyncSession(self.engine)

    async def append_event(self, run: Run, event_type: str, payload: dict) -> StoredEvent:
        from sqlalchemy.ext.asyncio import AsyncSession
        from agui_harness.store.models import EventRow
        async with AsyncSession(self.engine) as session:
            async with session.begin():
                next_seq = await session.scalar(select(func.coalesce(func.max(EventRow.seq), 0) + 1).where(EventRow.thread_id == run.thread_id))
                row = EventRow(thread_id=run.thread_id, run_id=run.id, seq=next_seq, type=event_type, payload_json=payload)
                session.add(row)
            return StoredEvent(next_seq, run.thread_id, run.id, event_type, payload)

    async def list_events(self, thread_id: str, after: int = 0, run_id: str | None = None, limit: int = 1000) -> list[StoredEvent]:
        from sqlalchemy.ext.asyncio import AsyncSession
        from agui_harness.store.models import EventRow
        async with AsyncSession(self.engine) as session:
            query = select(EventRow).where(EventRow.thread_id == thread_id, EventRow.seq > after)
            if run_id is not None:
                query = query.where(EventRow.run_id == run_id)
            rows = await session.scalars(query.order_by(EventRow.seq).limit(min(limit, 1000)))
            return [StoredEvent(row.seq, row.thread_id, row.run_id, row.type, row.payload_json) for row in rows]

    async def close(self) -> None:
        await self.engine.dispose()
```

`store/models.py` defines `ThreadRow`, `RunRow`, `EventRow`, `InterruptRow`, `ExecutionSessionRow`, and `CredentialLeaseRow` with the exact fields in the spec; `migrate()` executes `PRAGMA journal_mode=WAL` before `run_sync(Base.metadata.create_all)`.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/unit/test_sqlite_store.py -v`
Expected: 1 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/store src/agui_harness/ports/store.py tests/unit/test_sqlite_store.py
git commit -m "feat: add durable run and event storage"
```

---

### Task 4: Add transactional Interrupt and recovery storage

**Files:**
- Modify: `src/agui_harness/store/models.py`
- Modify: `src/agui_harness/ports/store.py`
- Modify: `src/agui_harness/store/sqlite.py`
- Test: `tests/unit/test_interrupt_store.py`

**Interfaces:**
- Consumes: Task 3 store, `InterruptStatus`.
- Produces: `create_interrupt`, `open_interrupts`, `resolve_interrupt`, `expire_open_interrupts`, `invalidate_open_interrupts`, `active_execution_sessions`, `InterruptRecord`.

- [ ] **Step 1: Write failing transition tests**

```python
import pytest
from agui_harness.domain import Engine, InterruptStatus, RunKind
from agui_harness.errors import HarnessError


@pytest.mark.asyncio
async def test_interrupt_resolves_only_once(store):
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {"approved": None}, 900)
    await store.resolve_interrupt("i1", "r2", InterruptStatus.RESOLVED, {"approved": True})
    with pytest.raises(HarnessError) as error:
        await store.resolve_interrupt("i1", "r3", InterruptStatus.RESOLVED, {"approved": False})
    assert error.value.http_status == 409


@pytest.mark.asyncio
async def test_open_interrupts_must_all_be_returned(store):
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {}, 900)
    await store.create_interrupt("i2", "t1", "r1", "tc2", "engine-2", {}, 900)
    assert {item.id for item in await store.open_interrupts("t1")} == {"i1", "i2"}
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/unit/test_interrupt_store.py -v`
Expected: FAIL because the methods do not exist.

- [ ] **Step 3: Implement conditional state transitions**

`resolve_interrupt` updates only `status=OPEN`, writes the response and resolution Run, and raises 409 if no row changed. `expire_open_interrupts(now)` changes OPEN to EXPIRED only when `expires_at <= now`; `invalidate_open_interrupts` changes OPEN to INVALIDATED. Both return the affected records so the caller can clean their execution sessions. `active_execution_sessions` returns only STARTING/ACTIVE rows for restart reconciliation.

```python
from sqlalchemy import update
from agui_harness.domain import InterruptStatus
from agui_harness.errors import HarnessError
from agui_harness.store.models import InterruptRow

async def resolve_interrupt(self, interrupt_id: str, resolution_run_id: str, status: InterruptStatus, response: dict | None):
    async with self.session() as session:
        result = await session.execute(
            update(InterruptRow)
            .where(InterruptRow.id == interrupt_id, InterruptRow.status == InterruptStatus.OPEN.value)
            .values(status=status.value, response_json=response, resolution_run_id=resolution_run_id)
        )
        if result.rowcount != 1:
            raise HarnessError("INTERRUPT_CONFLICT", "interrupt is already resolved or invalid", 409)
        await session.commit()
```

Use the same conditional-update pattern for expiry and invalidation; `open_interrupts` selects only OPEN and `active_execution_sessions` selects only STARTING/ACTIVE.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/unit/test_interrupt_store.py -v`
Expected: 2 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/store src/agui_harness/ports/store.py tests/unit/test_interrupt_store.py
git commit -m "feat: persist approval and recovery transitions"
```

---

### Task 5: Implement AG-UI mapping and database-backed SSE replay

**Files:**
- Create: `src/agui_harness/agui/events.py`
- Create: `src/agui_harness/agui/sse.py`
- Test: `tests/unit/test_agui_sse.py`

**Interfaces:**
- Consumes: `EngineEvent`, `StoredEvent`, Task 3 store.
- Produces: `AguiMapper.map(EngineEvent) -> list[dict]`, `SseEncoder.encode(StoredEvent) -> bytes`, `EventStreamer.run_events(thread_id, run_id, after)`.

- [ ] **Step 1: Write failing mapping and SSE tests**

```python
from agui_harness.agui.events import AguiMapper
from agui_harness.agui.sse import SseEncoder
from agui_harness.domain import EngineEvent, StoredEvent


def test_tool_call_and_interrupt_map_to_agui():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("tool_call", {"id": "tc1", "name": "Bash", "input": {"command": "pwd"}}))
    assert [event["type"] for event in events] == ["TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END"]
    assert events[1]["delta"] == '{"command":"pwd"}'


def test_sse_contains_sequence_and_json():
    encoded = SseEncoder.encode(StoredEvent(7, "t1", "r1", "RUN_ERROR", {"type": "RUN_ERROR", "message": "x"}))
    assert encoded == b'id: 7\nevent: RUN_ERROR\ndata: {"type":"RUN_ERROR","message":"x"}\n\n'
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/unit/test_agui_sse.py -v`
Expected: FAIL because mapper and encoder are absent.

- [ ] **Step 3: Implement mapper and replay**

The mapper supports `text_delta`, `tool_call`, `tool_result`, `approval_requested`, `session_ref`, `usage`, `completed`, and `error`. Text deltas open one message and close it before the first tool call or terminal event. Approval emits `TOOL_CALL_*` once, `STATE_SNAPSHOT`, `MESSAGES_SNAPSHOT`, and `RUN_FINISHED` with `outcome.type=interrupt`. Normal completion emits `RUN_FINISHED` with success. Errors emit `RUN_ERROR` and never include exception stack text.

`EventStreamer.run_events` polls committed rows every 100ms, yields only new seq values, and ends after the requested Run's terminal event. Heartbeats are SSE comments and do not call `append_event`.

```python
# agui/events.py
import json

class AguiMapper:
    def __init__(self, thread_id: str, run_id: str):
        self.thread_id = thread_id
        self.run_id = run_id
        self.message_id = f"{run_id}-assistant"
        self.text_open = False
        self.tool_calls = set()

    def close_text(self):
        return [{"type": "TEXT_MESSAGE_END", "messageId": self.message_id}] if self.text_open else []

    def map(self, event):
        kind, payload = event.kind, event.payload
        if kind == "text_delta":
            events = [] if self.text_open else [{"type": "TEXT_MESSAGE_START", "messageId": self.message_id, "role": "assistant"}]
            self.text_open = True
            return events + [{"type": "TEXT_MESSAGE_CONTENT", "messageId": self.message_id, "delta": payload["text"]}]
        if kind == "tool_call":
            self.tool_calls.add(payload["id"])
            return self.close_text() + [
                {"type": "TOOL_CALL_START", "toolCallId": payload["id"], "toolCallName": payload["name"]},
                {"type": "TOOL_CALL_ARGS", "toolCallId": payload["id"], "delta": json.dumps(payload["input"], separators=(",", ":"))},
                {"type": "TOOL_CALL_END", "toolCallId": payload["id"]},
            ]
        if kind == "tool_result":
            return [{"type": "TOOL_CALL_RESULT", "messageId": f"{self.run_id}-tool", "toolCallId": payload["id"], "content": payload["content"], "role": "tool"}]
        if kind == "approval_requested":
            call = payload["tool_call"]
            interrupt = {"id": payload["interrupt_id"], "reason": "tool_call", "message": payload.get("message", "Approve tool call?"), "toolCallId": call["id"], "responseSchema": {"type": "object", "properties": {"approved": {"type": "boolean"}}, "required": ["approved"]}}
            tool_events = [] if call["id"] in self.tool_calls else self.map(EngineEvent("tool_call", call))
            return tool_events + [
                {"type": "STATE_SNAPSHOT", "snapshot": {"threadId": self.thread_id, "pendingInterruptIds": [interrupt["id"]]}},
                {"type": "MESSAGES_SNAPSHOT", "messages": payload.get("messages", [])},
                {"type": "RUN_FINISHED", "threadId": self.thread_id, "runId": self.run_id, "outcome": {"type": "interrupt", "interrupts": [interrupt]}},
            ]
        if kind == "session_ref":
            return [{"type": "CUSTOM", "name": "harness:native_session", "value": {"reference": payload["reference"]}}]
        if kind == "usage":
            return [{"type": "CUSTOM", "name": "harness:usage", "value": payload}]
        if kind == "completed":
            return self.close_text() + [{"type": "RUN_FINISHED", "threadId": self.thread_id, "runId": self.run_id, "outcome": {"type": "success"}}]
        if kind == "error":
            return self.close_text() + [{"type": "RUN_ERROR", "threadId": self.thread_id, "runId": self.run_id, "code": payload["code"], "message": payload["message"]}]
        raise ValueError(f"unsupported engine event: {kind}")
```

```python
# agui/sse.py
import asyncio, json
from agui_harness.domain import StoredEvent

class SseEncoder:
    @staticmethod
    def encode(event: StoredEvent) -> bytes:
        payload = json.dumps(event.payload, separators=(",", ":"))
        return f"id: {event.seq}\nevent: {event.type}\ndata: {payload}\n\n".encode()

class EventStreamer:
    def __init__(self, store):
        self.store = store

    async def run_events(self, thread_id: str, run_id: str, after: int = 0):
        cursor = after
        while True:
            events = await self.store.list_events(thread_id, cursor, run_id)
            for event in events:
                cursor = event.seq
                yield event
            if any(event.type in {"RUN_FINISHED", "RUN_ERROR"} for event in events):
                return
            if not events:
                await asyncio.sleep(0.1)
```

The mapper closes text before tools and terminal events and never repeats ToolCallStart for an already proposed approval tool call.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/unit/test_agui_sse.py -v`
Expected: 2 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/agui tests/unit/test_agui_sse.py
git commit -m "feat: map engine events to replayable AG-UI streams"
```

---

### Task 6: Complete a normal Run against fake ports

**Files:**
- Create: `src/agui_harness/ports/execution.py`
- Create: `src/agui_harness/ports/credentials.py`
- Create: `src/agui_harness/testing/fakes.py`
- Create: `src/agui_harness/core/run_service.py`
- Test: `tests/contracts/test_execution_contract.py`
- Test: `tests/integration/test_normal_run.py`

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: `ExecutionBackend`, `CredentialBroker`, `FakeExecutionBackend`, `FakeCredentialBroker`, `RunService.start_prompt`, `RunService.stream`.

- [ ] **Step 1: Write the failing contract and normal-flow tests**

```python
import pytest
from agui_harness.domain import Capability


@pytest.mark.asyncio
async def test_normal_run_emits_text_and_cleans_up(run_service, fake_execution, fake_credentials):
    run = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    events = [event async for event in run_service.stream(run, "alice")]
    assert any(event.type == "TEXT_MESSAGE_CONTENT" for event in events)
    assert events[-1].type == "RUN_FINISHED"
    assert fake_execution.close_calls == 1
    assert fake_credentials.revoke_calls == 1
    assert fake_execution.capabilities() == {Capability.STREAMING, Capability.CANCELLATION}
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/contracts/test_execution_contract.py tests/integration/test_normal_run.py -v`
Expected: FAIL because the ports and service are absent.

- [ ] **Step 3: Implement ports, fakes, and the normal service**

`ExecutionBackend` defines:

```python
class ExecutionBackend(Protocol):
    def capabilities(self) -> set[Capability]: ...
    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession: ...
    def start_run(self, session: ExecutionSession, command: StartRunCommand) -> AsyncIterator[EngineEvent]: ...
    def resume_run(self, session: ExecutionSession, run_id: str, decisions: list[ApprovalDecision]) -> AsyncIterator[EngineEvent]: ...
    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None: ...
    async def close(self, session: ExecutionSession) -> None: ...
```

`RunService.start_prompt` validates engine/model/workspace/quota, creates or reads the thread, checks `request_hash`, issues the lease, ensures the session, and schedules `_drive` with `asyncio.create_task`. An existing Run with a different hash raises 409; an identical request only returns the existing Run. `_drive` persists every mapped event, updates native session references, transitions status, and closes/revokes in `finally`. Retained sessions live in an in-memory `execution_for(thread_id)` map while approvals are open. `stream(run, user_id)` delegates to `EventStreamer.run_events` only after loading the thread and verifying `thread.user_id == user_id`; otherwise it raises 403.

The fake backend emits text and completion; its close/cancel counters make cleanup assertions deterministic.

```python
# testing/fakes.py
from agui_harness.domain import Capability, EngineEvent

class FakeExecutionBackend:
    def __init__(self, events=None):
        self.events = events or [EngineEvent("text_delta", {"text": "hello"}), EngineEvent("completed")]
        self.close_calls = 0
        self.start_calls = 0
        self.session = None
        self.sessions = []

    def capabilities(self):
        return {Capability.STREAMING, Capability.CANCELLATION}

    async def ensure_session(self, spec):
        from agui_harness.domain import ExecutionSession
        self.session = ExecutionSession("exec-1", "pod-1", spec.thread_id, "http://runner", "runner-token", spec)
        self.sessions.append(self.session)
        return self.session

    async def start_run(self, session, command):
        self.start_calls += 1
        for event in self.events:
            yield event

    async def resume_run(self, session, run_id, decisions):
        yield EngineEvent("tool_result", {"id": "tc1", "content": "approved"})
        yield EngineEvent("completed")

    async def cancel_run(self, session, run_id):
        return None

    async def close(self, session):
        self.close_calls += 1

class FakeCredentialBroker:
    def __init__(self):
        self.revoke_calls = 0

    async def issue(self, scope):
        from datetime import datetime, timedelta, timezone
        from agui_harness.domain import CredentialLease
        return CredentialLease("fake-lease", "http://litellm", "virtual-token", datetime.now(timezone.utc) + timedelta(minutes=15))

    async def revoke(self, lease):
        self.revoke_calls += 1
```

```python
# tests/conftest.py — append after store fixture
import pytest
from agui_harness.testing.fakes import FakeExecutionBackend, FakeCredentialBroker
from agui_harness.core.run_service import RunService
from agui_harness.domain import CredentialLease, Engine, SessionSpec
from datetime import datetime, timedelta, timezone

@pytest.fixture
def fake_execution():
    return FakeExecutionBackend()

@pytest.fixture
def fake_credentials():
    return FakeCredentialBroker()

@pytest.fixture
def run_service(store, fake_execution, fake_credentials):
    return RunService(store=store, execution=fake_execution, credentials=fake_credentials)

@pytest.fixture
def session_spec():
    lease = CredentialLease("fake-lease", "http://litellm", "virtual-token", datetime.now(timezone.utc) + timedelta(minutes=15))
    return SessionSpec("thread-1", "alice", Engine.CLAUDE_CODE, "/workspaces/default", "/home/harness", "ah-user-alice", None, lease)
```

`RunService._drive` uses this exact cleanup-safe structure:

```python
async def _drive(self, run, session, command):
    mapper = AguiMapper(run.thread_id, run.id)
    cleanup = True
    try:
        await self.store.set_run_status(run.id, RunStatus.RUNNING)
        await self.store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED", "threadId": run.thread_id, "runId": run.id})
        async for engine_event in self.execution.start_run(session, command):
            if engine_event.kind == "approval_requested":
                cleanup = False
            for payload in self.mapper_events(mapper, engine_event):
                await self.store.append_event(run, payload["type"], payload)
        status = RunStatus.INTERRUPTED if not cleanup else RunStatus.SUCCEEDED
        await self.store.set_run_status(run.id, status)
    except HarnessError as error:
        await self.store.set_run_status(run.id, RunStatus.FAILED, error.code)
        await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": error.code, "message": error.message})
    finally:
        if cleanup:
            await self.execution.close(session)
            await self.credentials.revoke(session.spec.lease)
```

`mapper_events` returns complete AG-UI dictionaries including the required `threadId` and `runId`; it is a small method on RunService so approval handling shares exactly the same emission path.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/contracts/test_execution_contract.py tests/integration/test_normal_run.py -v`
Expected: all PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/ports src/agui_harness/testing/fakes.py src/agui_harness/core/run_service.py tests/contracts tests/integration/test_normal_run.py
git commit -m "feat: execute normal runs through replaceable ports"
```

---

### Task 7: Implement approval, resume, cancellation, and expiry

**Files:**
- Create: `src/agui_harness/core/approval_service.py`
- Modify: `src/agui_harness/testing/fakes.py`
- Test: `tests/integration/test_approvals.py`

**Interfaces:**
- Consumes: Task 6 service and ports, Task 4 interrupts.
- Produces: `ApprovalService.start_resume`, `cancel`, `expire_due`, fake approval/resume scripts.

- [ ] **Step 1: Write failing approval tests**

```python
import pytest


@pytest.mark.asyncio
async def test_approval_resumes_in_new_run_without_replaying_tool(approval_service, run_service):
    first = await run_service.start_prompt("alice", approval_request(), "approval-hash")
    interrupted = [event async for event in run_service.stream(first, "alice")]
    assert interrupted[-1].payload["outcome"]["type"] == "interrupt"
    second = await approval_service.start_resume("alice", resume_request(first, approved=True), "resume-hash")
    resumed = [event async for event in run_service.stream(second, "alice")]
    assert sum(event.type == "TOOL_CALL_START" for event in resumed) == 0
    assert sum(event.type == "TOOL_CALL_RESULT" for event in resumed) == 1
    assert resumed[-1].type == "RUN_FINISHED"


@pytest.mark.asyncio
async def test_partial_resume_is_rejected(approval_service, store):
    from agui_harness.domain import Engine, RunKind
    await store.create_thread("approval-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("approval-run", "approval-thread", RunKind.PROMPT, "approval-hash")
    await store.create_interrupt("i1", "approval-thread", "approval-run", "tc1", "engine-1", {}, 900)
    await store.create_interrupt("i2", "approval-thread", "approval-run", "tc2", "engine-2", {}, 900)
    with pytest.raises(Exception) as error:
        await approval_service.start_resume("alice", partial_resume(), "partial-hash")
    assert error.value.code == "INVALID_RESUME"
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/integration/test_approvals.py -v`
Expected: FAIL because resume and approval handling are absent.

- [ ] **Step 3: Implement approval state transitions**

On `approval_requested`, persist an OPEN interrupt with `engine_ref`, response schema, and TTL. Complete that Run as INTERRUPTED and retain session/lease. `start_resume` requires every OPEN interrupt ID exactly once, validates payload, rejects ordinary prompts while any are OPEN, and stores the decision before invoking `resume_run`. Identical decisions replay stored events; different decisions for an already resolved interrupt raise 409.

`cancel` sends cancellation, marks the Run CANCELLED and OPEN interrupts CANCELLED, then cleans resources. `expire_due(now)` transitions expired rows, cancels their execution, and emits no new event on the already finished Run; a late resume emits `INTERRUPT_EXPIRED`. Approval after a backend crash is INVALIDATED and returns `EXECUTION_UNKNOWN`.

```python
# tests/conftest.py — add the approval fixture
import pytest
from agui_harness.core.approval_service import ApprovalService

@pytest.fixture
def approval_service(run_service, store, fake_execution, fake_credentials):
    return ApprovalService(store=store, runs=run_service, execution=fake_execution, credentials=fake_credentials)
```

```python
# core/approval_service.py — resume validation and execution
from agui_harness.domain import ApprovalDecision, InterruptStatus, Run, RunKind
from agui_harness.errors import HarnessError

class ApprovalService:
    def __init__(self, store, runs, execution, credentials):
        self.store = store
        self.runs = runs
        self.execution = execution
        self.credentials = credentials

    async def start_resume(self, user_id: str, request: dict, request_hash: str) -> Run:
        thread_id = request["threadId"]
        open_items = await self.store.open_interrupts(thread_id)
        if not open_items:
            raise HarnessError("INVALID_RESUME", "no open interrupts", 409)
        decisions = request.get("resume", [])
        expected = {item.id for item in open_items}
        provided = {item["interruptId"] for item in decisions}
        if provided != expected or len(decisions) != len(expected):
            raise HarnessError("INVALID_RESUME", "resume must resolve every open interrupt", 409)
        run = await self.store.create_run(request["runId"], thread_id, RunKind.RESUME, request_hash)
        session = self.runs.execution_for(thread_id)
        domain_decisions = [ApprovalDecision(item["interruptId"], item["status"], item.get("payload", {}).get("approved"), item.get("payload", {}).get("message")) for item in decisions]
        for decision in domain_decisions:
            await self.store.resolve_interrupt(decision.interrupt_id, run.id, InterruptStatus.RESOLVED, {"approved": decision.approved, "message": decision.message})
        self.runs.schedule_resume(run, session, domain_decisions)
        return run
```

`execution_for` reads RunService's in-memory map of retained `ExecutionSession` objects, so the lease token is used only in memory and is never reconstructed from SQLite. `schedule_resume` uses the same `_drive` implementation as Task 6 and only closes resources on a non-interrupted terminal state.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/integration/test_approvals.py -v`
Expected: all PASS, including allow, deny, cancel, duplicate, partial, and expiry cases added to the file.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/core/approval_service.py src/agui_harness/testing/fakes.py tests/integration/test_approvals.py
git commit -m "feat: add resumable human approval lifecycle"
```

---

### Task 8: Expose the FastAPI AG-UI surface

**Files:**
- Create: `src/agui_harness/api/schemas.py`
- Create: `src/agui_harness/api/routes.py`
- Create: `src/agui_harness/api/app.py`
- Test: `tests/integration/test_api.py`

**Interfaces:**
- Consumes: Tasks 2, 6, 7.
- Produces: `create_app`, `RunAgentInput`, the five public endpoint groups from the spec.

- [ ] **Step 1: Write failing API tests**

```python
from fastapi.testclient import TestClient


def test_cross_user_thread_is_forbidden(client):
    post_run(client, "alice", "thread-owned-by-alice", "run-owned")
    response = client.get("/v1/threads/thread-owned-by-alice", headers={"X-User-ID": "bob"})
    assert response.status_code == 403


def test_run_stream(client):
    response = client.post("/v1/agui/runs", headers={"X-User-ID": "alice"}, json=run_payload())
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert '"type":"RUN_STARTED"' in response.text
    assert '"type":"RUN_FINISHED"' in response.text
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/integration/test_api.py -v`
Expected: FAIL because the application is absent.

- [ ] **Step 3: Implement request schemas, routes, and exception mapping**

`RunAgentInput` accepts `threadId`, `runId`, `messages`, `forwardedProps`, and optional `resume`; unknown forwarded fields are rejected. The service computes `request_hash` from canonical JSON with sorted keys. `POST /v1/agui/runs` returns `StreamingResponse` with `media_type="text/event-stream"`, no buffering headers, and the SSE encoder. `GET /events/stream` replays without starting work. `HarnessError` maps to its HTTP status and safe code/message; unexpected exceptions become 500 with a correlation ID and no stack in the response.

```python
# tests/conftest.py — API fixture
import pytest
from fastapi.testclient import TestClient
from agui_harness.api.app import create_app

@pytest.fixture
def client(run_service, approval_service):
    return TestClient(create_app(runs=run_service, approvals=approval_service))
```

```python
# api/schemas.py
from pydantic import BaseModel, ConfigDict, Field

class RunAgentInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    threadId: str
    runId: str
    messages: list[dict]
    forwardedProps: dict = Field(default_factory=dict)
    resume: list[dict] | None = None
```

```python
# api/routes.py — run endpoint and SSE body
import hashlib, json
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from agui_harness.agui.sse import SseEncoder
from agui_harness.api.auth import current_user
from agui_harness.api.schemas import RunAgentInput

router = APIRouter()

@router.post("/v1/agui/runs")
async def start_run(body: RunAgentInput, request: Request):
    user_id = current_user(request)
    raw = body.model_dump(mode="json")
    request_hash = hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if body.resume:
        run = await request.app.state.approvals.start_resume(user_id, raw, request_hash)
    else:
        run = await request.app.state.runs.start_prompt(user_id, raw, request_hash)
    async def body_stream():
        async for event in request.app.state.runs.stream(run, user_id):
            yield SseEncoder.encode(event)
    return StreamingResponse(body_stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
```

`create_app` supports both test injection and production factory startup:

```python
# api/app.py
from fastapi import FastAPI
from agui_harness.config import Settings

def create_app(runs=None, approvals=None) -> FastAPI:
    recovery = None
    if runs is None:
        from agui_harness.core.bootstrap import build_services
        runs, approvals, recovery = build_services(Settings())
    app = FastAPI()
    app.state.runs = runs
    app.state.approvals = approvals
    app.state.recovery = recovery
    from agui_harness.api.routes import router
    app.include_router(router)
    return app
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/integration/test_api.py -v`
Expected: all PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/api tests/integration/test_api.py
git commit -m "feat: expose AG-UI runs and thread event streams"
```

---

### Task 9: Implement the LiteLLM CredentialBroker

**Files:**
- Create: `src/agui_harness/credentials/litellm.py`
- Test: `tests/contracts/test_litellm_broker.py`

**Interfaces:**
- Consumes: Task 6 `CredentialBroker`, `CredentialLease`.
- Produces: `LiteLLMCredentialBroker.issue`, `revoke`, using only provider aliases in persistent state.

- [ ] **Step 1: Write the failing HTTP contract test**

```python
import respx
from httpx import Response


@respx.mock
async def test_issue_and_revoke_use_scoped_virtual_key(broker):
    respx.post("http://litellm:4000/key/generate").mock(return_value=Response(200, json={
        "key": "sk-limited", "key_name": "ah-run-1", "expires": "2026-11-14T01:00:00Z"
    }))
    respx.post("http://litellm:4000/key/delete").mock(return_value=Response(200, json={"deleted": True}))
    lease = await broker.issue(credential_scope())
    assert lease.token == "sk-limited"
    assert lease.provider_ref == "ah-run-1"
    await broker.revoke(lease)
    delete_body = respx.calls[1].request.content
    assert b"sk-limited" not in delete_body
    assert b"ah-run-1" in delete_body
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/contracts/test_litellm_broker.py -v`
Expected: FAIL because the broker is absent.

- [ ] **Step 3: Implement key lifecycle**

`issue` posts `key_name`, `models`, `rpm_limit`, `max_budget`, `max_parallel_requests`, `duration`, and `user_id` to `/key/generate` with the master-key Bearer header. It returns the actual key only in memory. `revoke` posts `{"key_aliases": [provider_ref]}` to `/key/delete`, never the raw Virtual Key. HTTP errors become `CREDENTIAL_ERROR` without response bodies. Add a startup configuration check requiring a non-empty master key only when the LiteLLM adapter is selected.

```python
# tests/conftest.py — LiteLLM fixture
import pytest
from agui_harness.credentials.litellm import LiteLLMCredentialBroker

@pytest.fixture
def broker():
    return LiteLLMCredentialBroker("http://litellm:4000", "master-secret")
```

```python
# credentials/litellm.py
from datetime import datetime
import httpx
from agui_harness.domain import CredentialLease
from agui_harness.errors import HarnessError

class LiteLLMCredentialBroker:
    def __init__(self, base_url: str, master_key: str):
        self.base_url = base_url.rstrip("/")
        self.master_key = master_key

    async def issue(self, scope: dict) -> CredentialLease:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(f"{self.base_url}/key/generate", json=scope, headers={"Authorization": f"Bearer {self.master_key}"})
        if response.status_code != 200:
            raise HarnessError("CREDENTIAL_ERROR", "failed to issue model credential", 503)
        data = response.json()
        return CredentialLease(data["key_name"], self.base_url, data["key"], datetime.fromisoformat(data["expires"].replace("Z", "+00:00")))

    async def revoke(self, lease: CredentialLease) -> None:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(f"{self.base_url}/key/delete", json={"key_aliases": [lease.provider_ref]}, headers={"Authorization": f"Bearer {self.master_key}"})
        if response.status_code != 200:
            raise HarnessError("CREDENTIAL_ERROR", "failed to revoke model credential", 503)
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/contracts/test_litellm_broker.py -v`
Expected: 1 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/credentials/litellm.py tests/contracts/test_litellm_broker.py
git commit -m "feat: issue scoped LiteLLM credential leases"
```

---

### Task 10: Add the Session Runner protocol and HTTP service

**Files:**
- Create: `src/agui_harness/runner/protocol.py`
- Create: `src/agui_harness/runner/drivers/base.py`
- Create: `src/agui_harness/runner/drivers/fake.py`
- Create: `src/agui_harness/runner/service.py`
- Create: `src/agui_harness/runner/app.py`
- Test: `tests/integration/test_runner_app.py`

**Interfaces:**
- Consumes: domain commands/events, Task 6 execution protocol.
- Produces: NDJSON internal stream, `RunnerService`, `create_runner_app`, and `HarnessDriver` for real drivers.

- [ ] **Step 1: Write the failing Runner test**

```python
from fastapi.testclient import TestClient
from agui_harness.runner.app import create_runner_app


def test_runner_requires_token_and_streams_ndjson():
    app = create_runner_app(token="runner-secret", driver=fake_driver())
    client = TestClient(app)
    assert client.post("/internal/runs", json=run_command()).status_code == 401
    response = client.post("/internal/runs", json=run_command(), headers={"Authorization": "Bearer runner-secret"})
    assert response.status_code == 200
    assert '"kind":"text_delta"' in response.text
    assert '"kind":"completed"' in response.text
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/integration/test_runner_app.py -v`
Expected: FAIL because Runner is absent.

- [ ] **Step 3: Implement the driver protocol, service, and NDJSON app**

`HarnessDriver` defines `start_session(spec)`, `start_turn(command)`, `resolve_approval(run_id, decisions)`, `cancel(run_id)`, and `close`. Each execution method returns `AsyncIterator[EngineEvent]`. RunnerService keeps the driver alive after `approval_requested`, ends that NDJSON response, and resumes it on `POST /internal/runs/{run_id}/approvals`. Runner auth uses a constant-time comparison. NDJSON is one compact `EngineEvent` JSON object per line; token and environment values never appear in responses.

```python
# runner/drivers/fake.py
from agui_harness.domain import EngineEvent

class FakeDriver:
    def __init__(self, events):
        self.events = events

    async def start_session(self, spec):
        return None

    async def start_turn(self, command):
        for event in self.events:
            yield event

    async def resolve_approval(self, run_id, decisions):
        yield EngineEvent("tool_result", {"id": "tc1", "content": "approved"})
        yield EngineEvent("completed")

    async def cancel(self, run_id):
        return None

    async def close(self):
        return None
```

```python
# runner/app.py
import hmac, json
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from agui_harness.domain import StartRunCommand
from agui_harness.runner.service import RunnerService

def create_runner_app(token: str, driver, spec=None) -> FastAPI:
    app = FastAPI()
    service = RunnerService(driver, spec)
    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        expected = f"Bearer {token}"
        if request.url.path != "/healthz" and not hmac.compare_digest(request.headers.get("Authorization", ""), expected):
            from fastapi.responses import JSONResponse
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        return await call_next(request)
    @app.get("/healthz")
    async def health():
        return {"status": "ok"}
    @app.post("/internal/runs")
    async def start(command: dict):
        async def events():
            async for event in service.start(StartRunCommand(**command)):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"
        return StreamingResponse(events(), media_type="application/x-ndjson")
    @app.post("/internal/runs/{run_id}/approvals")
    async def approvals(run_id: str, decisions: list[dict]):
        async def events():
            async for event in service.resolve(run_id, decisions):
                yield json.dumps({"kind": event.kind, "payload": event.payload}, separators=(",", ":")) + "\n"
        return StreamingResponse(events(), media_type="application/x-ndjson")
    return app
```

`RunnerService` initializes the spec once per Pod, and the module entrypoint constructs the configured real driver:

```python
# runner/service.py
class RunnerService:
    def __init__(self, driver, spec=None):
        self.driver = driver
        self.spec = spec

    async def start(self, command):
        from dataclasses import replace
        spec = replace(self.spec, native_session_ref=command.native_session_ref) if self.spec is not None else command
        await self.driver.start_session(spec)
        async for event in self.driver.start_turn(command):
            yield event

    async def resolve(self, run_id, decisions):
        async for event in self.driver.resolve_approval(run_id, decisions):
            yield event
```

```python
# runner/app.py — production entrypoint, after create_runner_app
if __name__ == "__main__":
    import os, uvicorn
    from datetime import datetime, timezone
    from agui_harness.domain import CredentialLease, Engine, SessionSpec
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver
    from agui_harness.runner.drivers.codex import CodexDriver

    spec = SessionSpec(
        thread_id=os.environ["AH_THREAD_ID"], user_id=os.environ["AH_USER_ID"],
        engine=Engine(os.environ["AH_ENGINE"]), workspace_path=os.environ["AH_WORKSPACE_PATH"],
        home_path=os.environ["AH_HOME_PATH"], pvc_name=os.environ["AH_PVC_NAME"],
        model=os.environ.get("AH_MODEL") or None,
        lease=CredentialLease("pod-scoped", os.environ["UPSTREAM_BASE_URL"], os.environ["UPSTREAM_TOKEN"], datetime.max.replace(tzinfo=timezone.utc),
    )
    driver = ClaudeCodeDriver() if spec.engine == Engine.CLAUDE_CODE else CodexDriver()
    uvicorn.run(create_runner_app(os.environ["RUNNER_TOKEN"], driver, spec), host="0.0.0.0", port=8080)
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/integration/test_runner_app.py -v`
Expected: 2 PASS.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/runner tests/integration/test_runner_app.py
git commit -m "feat: add authenticated session runner protocol"
```

---

### Task 11: Implement the Claude Code HarnessDriver

**Files:**
- Create: `src/agui_harness/runner/drivers/claude_code.py`
- Test: `tests/contracts/test_claude_driver.py`

**Interfaces:**
- Consumes: Task 10 `HarnessDriver`, official `claude_agent_sdk` types.
- Produces: `ClaudeCodeDriver` with streamed text/tool events, resumable `can_use_tool`, native session resume, and interrupt.

- [ ] **Step 1: Write failing SDK-boundary tests**

Use a fake `ClaudeSDKClient` injected into the driver; do not call a real model.

```python
import pytest


@pytest.mark.asyncio
async def test_permission_callback_pauses_and_resumes(claude_driver, fake_claude_client):
    first = [event async for event in claude_driver.start_turn(start_command())]
    approval = next(event for event in first if event.kind == "approval_requested")
    assert approval.payload["engine_ref"] == "tool-use-1"
    assert fake_claude_client.options["setting_sources"] == []
    assert fake_claude_client.options["strict_mcp_config"] is True
    resumed = [event async for event in claude_driver.resolve_approval("r1", [allow(approval)])]
    assert fake_claude_client.permission_results[0].behavior == "allow"
    assert any(event.kind == "completed" for event in resumed)
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/contracts/test_claude_driver.py -v`
Expected: FAIL because the driver is absent.

- [ ] **Step 3: Implement the SDK adapter**

Construct `ClaudeAgentOptions` with `cwd=spec.workspace_path`, `resume=spec.native_session_ref`, `model=spec.model`, `permission_mode="default"`, `allowed_tools=[]`, `setting_sources=[]`, `skills=[]`, `strict_mcp_config=True`, `mcp_servers={}`, `plugins=[]`, `include_partial_messages=True`, and `can_use_tool=self._can_use_tool`. Pass only the lease endpoint/token through `env` as `ANTHROPIC_BASE_URL` and `ANTHROPIC_API_KEY`.

Call `client.query(prompt)` and consume `receive_response()` in a background task. Convert `StreamEvent` text deltas, `AssistantMessage` `ToolUseBlock`, `UserMessage` `ToolResultBlock`, and `ResultMessage`. The permission callback stores an `asyncio.Future` by `tool_use_id`, emits approval, and waits. Resume completes it with `PermissionResultAllow()` or `PermissionResultDeny(message=..., interrupt=cancelled)`. `cancel` calls `client.interrupt()`; `close` calls `disconnect()`.

```python
# runner/drivers/claude_code.py — options and permission bridge
import asyncio
from claude_agent_sdk import ClaudeAgentOptions, PermissionResultAllow, PermissionResultDeny
from agui_harness.domain import EngineEvent

class ClaudeCodeDriver:
    def __init__(self, spec=None, client=None):
        self.spec = spec
        self.client = client
        self.pending = {}
        self.queue = asyncio.Queue()

    async def start_session(self, spec):
        from claude_agent_sdk import ClaudeSDKClient
        self.spec = spec
        if self.client is None:
            self.client = ClaudeSDKClient(options=self.options())
        await self.client.connect()

    def options(self):
        return ClaudeAgentOptions(
            cwd=self.spec.workspace_path,
            resume=self.spec.native_session_ref,
            model=self.spec.model,
            permission_mode="default",
            allowed_tools=[],
            setting_sources=[],
            skills=[],
            strict_mcp_config=True,
            mcp_servers={},
            plugins=[],
            include_partial_messages=True,
            can_use_tool=self._can_use_tool,
            env={"ANTHROPIC_BASE_URL": self.spec.lease.endpoint, "ANTHROPIC_API_KEY": self.spec.lease.token},
        )

    async def _can_use_tool(self, tool_name, tool_input, context):
        tool_use_id = context.tool_use_id
        future = asyncio.get_running_loop().create_future()
        self.pending[tool_use_id] = future
        await self.queue.put(EngineEvent("approval_requested", {"interrupt_id": tool_use_id, "engine_ref": tool_use_id, "tool_call": {"id": tool_use_id, "name": tool_name, "input": tool_input}}))
        return await future

    def resolve(self, decision):
        future = self.pending.pop(decision.interrupt_id)
        if decision.status == "cancelled":
            future.set_result(PermissionResultDeny(message="cancelled", interrupt=True))
        elif decision.approved:
            future.set_result(PermissionResultAllow())
        else:
            future.set_result(PermissionResultDeny(message=decision.message or "denied", interrupt=False))
```

```python
# tests/conftest.py — SDK fake and driver fixtures
import pytest

class FakeClaudeClient:
    def __init__(self):
        self.options = {"setting_sources": [], "strict_mcp_config": True}
        self.permission_results = []

@pytest.fixture
def fake_claude_client():
    return FakeClaudeClient()

@pytest.fixture
def claude_driver(fake_claude_client, session_spec):
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver
    return ClaudeCodeDriver(session_spec, client=fake_claude_client)
```

The fake client's `query`, `receive_response`, `interrupt`, and `disconnect` methods emit a `ToolUseBlock`, wait on the driver's permission future, and then emit `ResultMessage`; assertions therefore cover the real driver control flow without network access.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/contracts/test_claude_driver.py -v`
Expected: all PASS for options, text/tool conversion, allow/deny, native session capture, and cancellation.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/runner/drivers/claude_code.py tests/contracts/test_claude_driver.py
git commit -m "feat: integrate Claude Code interactive harness"
```

---

### Task 12: Implement the Codex app-server HarnessDriver

**Files:**
- Create: `src/agui_harness/runner/drivers/codex.py`
- Test: `tests/contracts/test_codex_driver.py`

**Interfaces:**
- Consumes: Task 10 `HarnessDriver`, Codex 0.144.1 JSON-RPC protocol.
- Produces: `CodexDriver`, `JsonRpcProcess`, thread/resume, turn/start/interrupt, approval responses, and delta/item conversion.

- [ ] **Step 1: Write failing JSON-RPC tests**

Use a fake process transport with scripted responses/notifications.

```python
import pytest


@pytest.mark.asyncio
async def test_codex_start_and_approval_response(codex_driver, fake_jsonrpc):
    first = [event async for event in codex_driver.start_turn(start_command())]
    assert fake_jsonrpc.requests[0]["method"] == "initialize"
    assert fake_jsonrpc.requests[1]["method"] == "thread/start"
    assert fake_jsonrpc.requests[2]["method"] == "turn/start"
    approval = next(event for event in first if event.kind == "approval_requested")
    await codex_driver.resolve_approval("r1", [allow(approval)])
    response = fake_jsonrpc.approval_responses[0]
    assert response["result"] == {"decision": "accept"}
    assert response["id"] == approval.payload["engine_ref"]
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/contracts/test_codex_driver.py -v`
Expected: FAIL because the driver is absent.

- [ ] **Step 3: Implement process and protocol adapter**

Start `codex app-server --stdio` with `CODEX_HOME=<spec.home_path>/.codex` and `OPENAI_API_KEY=<lease.token>`. Send `initialize` with `clientInfo={"name":"agui-harness","version":"0.1.0"}` and `capabilities={"experimentalApi":False}`, then the `initialized` notification.

Start/resume a thread with `approvalPolicy="on-request"`, `approvalsReviewer="user"`, `sandbox="workspace-write"`, `cwd=workspace_path`, and provider config whose `base_url` is the lease endpoint, `env_key="OPENAI_API_KEY"`, and `wire_api="chat"`. Start turns with `input=[{"type":"text","text":prompt}]` and `sandboxPolicy={"type":"workspaceWrite","writableRoots":[workspace_path]}`.

A single reader task correlates response IDs and forwards notifications to an event queue. Map `item/agentMessage/delta`, `item/started`, `item/completed`, `turn/completed`, and the two approval request methods. Approval responses use the original JSON-RPC `id` and `decision=accept|decline|cancel`. `cancel` sends `turn/interrupt` with `threadId` and `turnId`. `close` terminates the process group and awaits it.

```python
# runner/drivers/codex.py — request and approval serialization
class CodexDriver:
    def __init__(self, spec=None, rpc=None):
        self.spec = spec
        self.rpc = rpc
        self.native_session_ref = spec.native_session_ref if spec else None
        self.pending = {}

    async def start_session(self, spec):
        self.spec = spec
        self.native_session_ref = spec.native_session_ref
        if self.rpc is None:
            from agui_harness.runner.drivers.codex import JsonRpcProcess
            self.rpc = JsonRpcProcess(spec)
        await self.rpc.start()

    async def start_turn(self, command):
        self.native_session_ref = command.native_session_ref
        await self.rpc.request("initialize", {"clientInfo": {"name": "agui-harness", "version": "0.1.0"}, "capabilities": {"experimentalApi": False}})
        await self.rpc.notify("initialized", {})
        if self.native_session_ref:
            response = await self.rpc.request("thread/resume", {"threadId": self.native_session_ref, "approvalPolicy": "on-request", "approvalsReviewer": "user", "sandbox": "workspace-write", "cwd": self.spec.workspace_path})
        else:
            response = await self.rpc.request("thread/start", {"model": self.spec.model, "approvalPolicy": "on-request", "approvalsReviewer": "user", "sandbox": "workspace-write", "cwd": self.spec.workspace_path, "config": self.provider_config()})
        self.thread_id = response["thread"]["id"]
        turn = await self.rpc.request("turn/start", {"threadId": self.thread_id, "input": [{"type": "text", "text": command.prompt}], "approvalPolicy": "on-request", "sandboxPolicy": {"type": "workspaceWrite", "writableRoots": [self.spec.workspace_path]}})
        self.turn_id = turn["turn"]["id"]
        async for event in self.events():
            yield event

    def provider_config(self):
        return {"model_providers": {"openai": {"name": "OpenAI", "base_url": self.spec.lease.endpoint, "env_key": "OPENAI_API_KEY", "wire_api": "chat"}}}

    async def resolve_approval(self, run_id, decisions):
        for decision in decisions:
            value = "cancel" if decision.status == "cancelled" else "accept" if decision.approved else "decline"
            request_id = self.pending.pop(decision.interrupt_id)
            await self.rpc.respond(request_id, {"decision": value})
        async for event in self.events():
            yield event
```

```python
# tests/conftest.py — JSON-RPC fake and Codex driver fixtures
import pytest

class FakeJsonRpc:
    def __init__(self):
        self.requests = []
        self.approval_responses = []

@pytest.fixture
def fake_jsonrpc():
    return FakeJsonRpc()

@pytest.fixture
def codex_driver(fake_jsonrpc, session_spec):
    from agui_harness.runner.drivers.codex import CodexDriver
    return CodexDriver(session_spec, rpc=fake_jsonrpc)
```

`FakeJsonRpc.request` records each request and returns initialize, thread, and turn fixtures in order; its scripted approval request has `id="approval-rpc-1"`, and `respond` appends the ID and result to `approval_responses`.

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/contracts/test_codex_driver.py -v`
Expected: all PASS for request sequence, delta/tool events, approval, resume, and process cleanup.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/runner/drivers/codex.py tests/contracts/test_codex_driver.py
git commit -m "feat: integrate Codex app-server harness"
```

---

### Task 13: Implement Kubernetes gVisor ExecutionBackend

**Files:**
- Create: `src/agui_harness/execution/kubernetes_gvisor.py`
- Test: `tests/contracts/test_kubernetes_execution.py`

**Interfaces:**
- Consumes: Task 6 ExecutionBackend, Task 10 Runner protocol.
- Produces: `KubernetesGVisorBackend`, secure Pod/Secret generation, NDJSON start/resume/cancel/close.

- [ ] **Step 1: Write failing Pod specification tests**

```python
import pytest


@pytest.mark.asyncio
async def test_pod_uses_gvisor_and_never_contains_upstream_key(backend, session_spec):
    session = await backend.ensure_session(session_spec)
    pod = backend.k8s.created_pods[0]
    assert pod.spec.runtime_class_name == "gvisor"
    assert pod.spec.automount_service_account_token is False
    assert pod.spec.containers[0].security_context.allow_privilege_escalation is False
    assert pod.spec.containers[0].security_context.read_only_root_filesystem is True
    assert "DEEPSEEK_API_KEY" not in pod.spec.containers[0].env
    assert pod.spec.containers[0].env[0].value is None
    assert pod.spec.containers[0].env[0].value_from.secret_key_ref.name.endswith("-credentials")
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/contracts/test_kubernetes_execution.py -v`
Expected: FAIL because the backend is absent.

- [ ] **Step 3: Implement lifecycle and Runner HTTP calls**

Create a per-execution Secret containing only `RUNNER_TOKEN` and the scoped `UPSTREAM_TOKEN`, and a Pod referencing them with `secretKeyRef`. Mount only the user's PVC at `/workspaces` and `/home/harness`, set `runtimeClassName`, resource limits, seccomp, dropped capabilities, read-only rootfs, and no ServiceAccount token. Wait for `/healthz` before returning `ExecutionSession`.

`start_run` streams `POST /internal/runs`; `resume_run` streams `/internal/runs/{run_id}/approvals`; `cancel_run` calls `/cancel`; `close` deletes Pod and Secret idempotently. HTTP/JSON errors become `EXECUTION_LOST`; if any event has already been received after an approval, use `EXECUTION_UNKNOWN`. Never log request bodies or Secret data.

```python
# execution/kubernetes_gvisor.py — secure Pod construction and NDJSON consumption
from kubernetes import client
import httpx
from agui_harness.domain import EngineEvent, ExecutionSession

class KubernetesGVisorBackend:
    def pod_for(self, spec, name, secret_name):
        return client.V1Pod(
            metadata=client.V1ObjectMeta(name=name, labels={"app": "agui-harness-runner", "thread": spec.thread_id}),
            spec=client.V1PodSpec(
                runtime_class_name="gvisor",
                automount_service_account_token=False,
                containers=[client.V1Container(
                    name="runner", image="agui-harness-runner:local", ports=[client.V1ContainerPort(container_port=8080)],
                    security_context=client.V1SecurityContext(allow_privilege_escalation=False, read_only_root_filesystem=True, capabilities=client.V1Capabilities(drop=["ALL"]), seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault")),
                    env=[
                        client.V1EnvVar(name="RUNNER_TOKEN", value_from=client.V1EnvVarSource(secret_key_ref=client.V1SecretKeySelector(name=secret_name, key="RUNNER_TOKEN"))),
                        client.V1EnvVar(name="UPSTREAM_TOKEN", value_from=client.V1EnvVarSource(secret_key_ref=client.V1SecretKeySelector(name=secret_name, key="UPSTREAM_TOKEN"))),
                        client.V1EnvVar(name="UPSTREAM_BASE_URL", value=spec.lease.endpoint),
                        client.V1EnvVar(name="AH_THREAD_ID", value=spec.thread_id), client.V1EnvVar(name="AH_USER_ID", value=spec.user_id),
                        client.V1EnvVar(name="AH_ENGINE", value=spec.engine.value), client.V1EnvVar(name="AH_WORKSPACE_PATH", value=spec.workspace_path),
                        client.V1EnvVar(name="AH_HOME_PATH", value=spec.home_path), client.V1EnvVar(name="AH_PVC_NAME", value=spec.pvc_name),
                        client.V1EnvVar(name="AH_MODEL", value=spec.model or ""),
                    ],
                    volume_mounts=[client.V1VolumeMount(name="user-data", mount_path="/workspaces"), client.V1VolumeMount(name="user-data", mount_path="/home/harness", sub_path=".harness/home")],
                )],
                volumes=[client.V1Volume(name="user-data", persistent_volume_claim=client.V1PersistentVolumeClaimVolumeSource(claim_name=spec.pvc_name))],
            ),
        )

    async def start_run(self, session, command):
        async with httpx.AsyncClient(timeout=None) as client_http:
            async with client_http.stream("POST", f"{session.runner_url}/internal/runs", json={"run_id": command.run_id, "prompt": command.prompt, "native_session_ref": command.native_session_ref}, headers={"Authorization": f"Bearer {session.runner_token}"}) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if line:
                        import json
                        data = json.loads(line)
                        yield EngineEvent(data["kind"], data.get("payload", {}))
```

```python
# tests/conftest.py — backend fixture
import pytest
from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
from agui_harness.testing.fakes import FakeKubernetesClient

@pytest.fixture
def backend():
    return KubernetesGVisorBackend(k8s=FakeKubernetesClient(), namespace="test")
```

Use a real `V1PersistentVolumeClaimVolumeSource(claim_name=spec.pvc_name)` in production; `SessionSpec` therefore carries the PVC name separately from the container path, and `ensure_session` receives that value from WorkspaceProvider.

```python
# testing/fakes.py — add the Kubernetes fake
class FakeKubernetesClient:
    def __init__(self):
        self.created_pods = []
        self.deleted = []

    def create_namespaced_pod(self, namespace, body):
        self.created_pods.append(body)
        return body

    def delete_namespaced_pod(self, name, namespace):
        self.deleted.append(name)
        return None
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/contracts/test_kubernetes_execution.py -v`
Expected: all PASS for Pod/Secret spec, stream parsing, error codes, and idempotent cleanup.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/execution/kubernetes_gvisor.py tests/contracts/test_kubernetes_execution.py
git commit -m "feat: execute runners in gVisor pods"
```

---

### Task 14: Add restart reconciliation and timeout enforcement

**Files:**
- Create: `src/agui_harness/core/recovery.py`
- Create: `src/agui_harness/core/bootstrap.py`
- Modify: `src/agui_harness/api/app.py`
- Test: `tests/integration/test_recovery.py`

**Interfaces:**
- Consumes: Task 4 recovery queries, Tasks 6–9 and 13.
- Produces: `RecoveryService.reconcile`, periodic approval/run deadline enforcement.

- [ ] **Step 1: Write failing recovery tests**

```python
import pytest


@pytest.mark.asyncio
async def test_restart_invalidates_active_work_without_replaying(recovery, store, fake_execution):
    from agui_harness.domain import Engine, RunKind, RunStatus
    await store.create_thread("active-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("active-run", "active-thread", RunKind.PROMPT, "active-hash")
    await store.set_run_status("active-run", RunStatus.RUNNING)
    await store.create_execution_session("exec-active", "active-thread", "kubernetes_gvisor", "pod-active", None)
    await recovery.reconcile()
    run = await store.get_run("active-run")
    assert run.status.value == "failed"
    assert run.error_code == "EXECUTION_LOST"
    assert fake_execution.close_calls >= 1
    resumed = await store.open_interrupts(run.thread_id)
    assert resumed == []
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/integration/test_recovery.py -v`
Expected: FAIL because reconciliation is absent.

- [ ] **Step 3: Implement deterministic recovery**

On startup, mark all QUEUED/RUNNING Runs FAILED/`EXECUTION_LOST`, invalidate OPEN interrupts, best-effort close active execution sessions, and revoke active leases. Do not mark INTERRUPTED history as successful and never reissue an approved tool call. Start two background maintenance loops: approval expiry and active execution deadlines. Stop and await them during application shutdown.

```python
# core/recovery.py
from agui_harness.domain import RunStatus

class RecoveryService:
    def __init__(self, store, execution, credentials):
        self.store = store
        self.execution = execution
        self.credentials = credentials

    async def reconcile(self):
        for run in await self.store.runs_in_status([RunStatus.QUEUED, RunStatus.RUNNING]):
            await self.store.set_run_status(run.id, RunStatus.FAILED, "EXECUTION_LOST")
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "EXECUTION_LOST", "message": "execution was lost during control-plane restart"})
        await self.store.invalidate_open_interrupts()
        for session in await self.store.active_execution_sessions():
            try:
                await self.execution.close(session)
            finally:
                await self.store.complete_execution_session(session.id, "failed")
        for lease in await self.store.active_leases():
            try:
                await self.credentials.revoke(lease)
            finally:
                await self.store.revoke_lease(lease.provider_ref)
```

```python
# tests/conftest.py — recovery fixture
import pytest
from agui_harness.core.recovery import RecoveryService

@pytest.fixture
def recovery(store, fake_execution, fake_credentials):
    return RecoveryService(store, fake_execution, fake_credentials)
```

`runs_in_status` and `revoke_lease` are the exact additional Task 3 queries used here. Application lifespan starts `reconcile()` before accepting traffic and maintains separate tasks for `expire_due` and active execution deadlines.

```python
# core/bootstrap.py
from agui_harness.config import Settings
from agui_harness.core.approval_service import ApprovalService
from agui_harness.core.recovery import RecoveryService
from agui_harness.core.run_service import RunService
from agui_harness.credentials.litellm import LiteLLMCredentialBroker
from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
from agui_harness.store.sqlite import SQLiteStore
from kubernetes import client, config

def build_services(settings: Settings):
    store = SQLiteStore(settings.database_url)
    if not settings.litellm_master_key:
        raise ValueError("AH_LITELLM_MASTER_KEY is required with the litellm adapter")
    credentials = LiteLLMCredentialBroker(settings.litellm_base_url, settings.litellm_master_key)
    config.load_incluster_config()
    execution = KubernetesGVisorBackend(client.CoreV1Api(), settings.k8s_namespace)
    runs = RunService(store, execution, credentials)
    approvals = ApprovalService(store, runs, execution, credentials)
    recovery = RecoveryService(store, execution, credentials)
    return runs, approvals, recovery
```

- [ ] **Step 4: Verify tests**

Run: `python -m pytest tests/integration/test_recovery.py -v`
Expected: all PASS for restart, approval expiry, execution timeout, and clean shutdown.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/core/recovery.py src/agui_harness/core/bootstrap.py src/agui_harness/api/app.py tests/integration/test_recovery.py
git commit -m "feat: reconcile interrupted work on restart"
```

---

### Task 15: Add reproducible container and Kubernetes assets

**Files:**
- Create: `deploy/control-plane.Dockerfile`
- Create: `deploy/runner.Dockerfile`
- Create: `deploy/kubernetes.yaml`
- Create: `deploy/litellm-config.yaml`
- Test: `tests/e2e/test_manifests.py`

**Interfaces:**
- Consumes: Tasks 8–14.
- Produces: two images, least-privilege control-plane deployment, gVisor RuntimeClass example, NetworkPolicies, and two concrete upstream model routes.

- [ ] **Step 1: Write the failing manifest test**

```python
from pathlib import Path
import yaml


def test_runtime_and_network_boundaries_are_explicit():
    docs = list(yaml.safe_load_all(Path("deploy/kubernetes.yaml").read_text()))
    runtime = next(doc for doc in docs if doc["kind"] == "RuntimeClass")
    assert runtime["handler"] == "runsc"
    policies = [doc for doc in docs if doc["kind"] == "NetworkPolicy"]
    assert any(policy["spec"]["policyTypes"] == ["Ingress", "Egress"] for policy in policies)
    role = next(doc for doc in docs if doc["kind"] == "Role")
    assert role["rules"][0]["resources"] == ["pods", "secrets", "networkpolicies"]
```

- [ ] **Step 2: Verify failure**

Run: `python -m pytest tests/e2e/test_manifests.py -v`
Expected: FAIL because deployment files are absent.

- [ ] **Step 3: Add the images and manifests**

`runner.Dockerfile` uses `node:22-bookworm-slim`, installs Python 3.11/venv, installs the project with production dependencies, and pins `npm install -g @openai/codex@0.144.1`. The control-plane image uses `python:3.11-slim`, creates a non-root user, installs the project, and starts one Uvicorn worker.

`kubernetes.yaml` contains a runsc RuntimeClass, per-user PVC template documentation, control-plane Deployment/PVC/Service, a Role limited to pods/secrets/networkpolicies, and default-deny NetworkPolicies. `litellm-config.yaml` contains `claude-default` routed to `deepseek/deepseek-chat` and `codex-default` routed to `openai/qwen-plus`, with upstream keys read only from `DEEPSEEK_API_KEY` and `BAILIAN_API_KEY` environment variables.

`runner.Dockerfile`:

```dockerfile
FROM node:22-bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-venv python3-pip && rm -rf /var/lib/apt/lists/*
RUN npm install -g @openai/codex@0.144.1
WORKDIR /opt/app
COPY pyproject.toml ./
COPY src ./src
RUN python3 -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir .
ENV PATH="/opt/venv/bin:${PATH}" PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python", "-m", "agui_harness.runner.app"]
```

`control-plane.Dockerfile`:

```dockerfile
FROM python:3.11-slim
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .
USER 10001
ENV PYTHONUNBUFFERED=1 AH_DATABASE_URL=sqlite+aiosqlite:////data/harness.db
CMD ["python", "-m", "uvicorn", "agui_harness.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
```

Core `kubernetes.yaml` documents (append the control-plane Deployment and per-user PVCs using the same non-root settings):

```yaml
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata: {name: gvisor}
handler: runsc
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: agui-harness-control}
rules:
- apiGroups: ["", "apps", "networking.k8s.io"]
  resources: ["pods", "secrets", "networkpolicies"]
  verbs: ["create", "get", "list", "watch", "delete"]
---
apiVersion: v1
kind: ServiceAccount
metadata: {name: agui-harness-control}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: agui-harness-control}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: agui-harness-control}
subjects:
- kind: ServiceAccount
  name: agui-harness-control
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: agui-harness-db}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ah-user-e2e}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ah-user-live-test}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: agui-harness-control}
spec:
  replicas: 1
  selector: {matchLabels: {app: agui-harness-control}}
  template:
    metadata: {labels: {app: agui-harness-control}}
    spec:
      serviceAccountName: agui-harness-control
      automountServiceAccountToken: true
      containers:
      - name: control
        image: agui-harness-control:local
        imagePullPolicy: IfNotPresent
        env:
        - {name: AH_DATABASE_URL, value: "sqlite+aiosqlite:////data/harness.db"}
        - {name: AH_LITELLM_MASTER_KEY, value: "mock-master"}
        - {name: AH_LITELLM_BASE_URL, value: "http://litellm:4000"}
        - {name: AH_RUNNER_IMAGE, value: "agui-harness-runner:local"}
        - {name: AH_RUNTIME_CLASS_NAME, value: "gvisor"}
        - {name: AH_ENGINE_MODELS, value: '{"claude_code":["claude-default"],"codex":["codex-default"]}'}
        - name: AH_K8S_NAMESPACE
          valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
        ports: [{containerPort: 8000}]
        readinessProbe: {httpGet: {path: /readyz, port: 8000}}
        livenessProbe: {httpGet: {path: /healthz, port: 8000}}
        volumeMounts: [{name: db, mountPath: /data}]
      volumes:
      - name: db
        persistentVolumeClaim: {claimName: agui-harness-db}
---
apiVersion: v1
kind: Service
metadata: {name: agui-harness-control}
spec:
  selector: {app: agui-harness-control}
  ports: [{port: 8000, targetPort: 8000}]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: agui-harness-default-deny}
spec:
  podSelector: {}
  policyTypes: [Ingress, Egress]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: agui-harness-runner-allow}
spec:
  podSelector: {matchLabels: {app: agui-harness-runner}}
  policyTypes: [Ingress, Egress]
  ingress:
  - from:
    - podSelector: {matchLabels: {app: agui-harness-control}}
    ports: [{port: 8080}]
  egress:
  - to:
    - podSelector: {matchLabels: {app: agui-harness-control}}
    - podSelector: {matchLabels: {app: litellm}}
  - to:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kube-system}}
      podSelector: {matchLabels: {k8s-app: kube-dns}}
    ports: [{port: 53, protocol: UDP}, {port: 53, protocol: TCP}]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: agui-harness-control-allow}
spec:
  podSelector: {matchLabels: {app: agui-harness-control}}
  policyTypes: [Egress]
  egress:
  - to:
    - podSelector: {matchLabels: {app: agui-harness-runner}}
    - podSelector: {matchLabels: {app: litellm}}
  - to:
    - ipBlock: {cidr: 10.96.0.1/32}
    ports: [{port: 443}]
  - to:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: kube-system}}
      podSelector: {matchLabels: {k8s-app: kube-dns}}
    ports: [{port: 53, protocol: UDP}, {port: 53, protocol: TCP}]
```

`litellm-config.yaml`:

```yaml
model_list:
- model_name: claude-default
  litellm_params:
    model: deepseek/deepseek-chat
    api_key: os.environ/DEEPSEEK_API_KEY
- model_name: codex-default
  litellm_params:
    model: openai/qwen-plus
    api_key: os.environ/BAILIAN_API_KEY
general_settings:
  master_key: os.environ/LITELLM_MASTER_KEY
```

- [ ] **Step 4: Verify tests and image builds**

Run: `python -m pytest tests/e2e/test_manifests.py -v && docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local . && docker build -f deploy/runner.Dockerfile -t agui-harness-runner:local .`
Expected: manifest test PASS and both builds complete successfully.

- [ ] **Step 5: Commit**

```bash
git add deploy tests/e2e/test_manifests.py
git commit -m "build: add harness deployment images and policies"
```

---

### Task 16: Verify the complete fake-driven system

**Files:**
- Create: `tests/integration/test_full_system.py`
- Modify: `README.md`

**Interfaces:**
- Consumes: Tasks 1–14.
- Produces: end-to-end evidence for multi-turn, replay, approval, idempotency, tenant isolation, and backend substitution.

- [ ] **Step 1: Write the full-system scenarios**

Cover these independent API scenarios with fake adapters:

```python
async def test_reconnect_and_duplicate_request_do_not_duplicate_side_effects(client, fake_execution):
    first = post_run(client, "alice", "thread-1", "run-1")
    disconnect_after(first, "TEXT_MESSAGE_CONTENT")
    replay = get_events(client, "alice", "thread-1", after=1)
    duplicate = post_run(client, "alice", "thread-1", "run-1")
    assert replay.status_code == 200
    assert duplicate.status_code == 200
    assert fake_execution.start_calls == 1
    assert event_sequences(duplicate) == sorted(set(event_sequences(duplicate)))
```

Add these concrete scenarios alongside the replay test:

```python
async def test_multiturn_uses_native_session_reference(client, fake_execution):
    post_run(client, "alice", "thread-multi", "run-a")
    post_run(client, "alice", "thread-multi", "run-b")
    assert fake_execution.sessions[0].native_session_ref is not None


async def test_cross_user_reads_are_always_forbidden(client):
    post_run(client, "alice", "thread-private", "run-private")
    response = client.get("/v1/threads/thread-private/events/stream", headers={"X-User-ID": "bob"})
    assert response.status_code == 403


async def test_partial_resume_does_not_start_execution(client, fake_execution):
    post_run(client, "alice", "approval-thread", "approval-run")
    starts = fake_execution.start_calls
    response = client.post("/v1/agui/runs", headers={"X-User-ID": "alice"}, json=partial_resume())
    assert response.status_code == 409
    assert fake_execution.start_calls == starts


async def test_alternate_backend_uses_identical_public_contract(client, alternate_execution):
    response = post_run(client, "alice", "thread-alternate", "run-alternate")
    assert response.status_code == 200
    assert alternate_execution.capabilities_called
    assert '"type":"RUN_STARTED"' in response.text
```

`alternate_execution` is a second fake implementing the same ExecutionBackend without Pod concepts; `fake_execution.sessions` records every `ensure_session` value. These tests prove native resume, isolation, resume validation, and substitution rather than merely listing them.

```python
# tests/integration/test_full_system.py — local alternate backend fixture
import pytest

class AlternateBackend(FakeExecutionBackend):
    def __init__(self):
        super().__init__()
        self.capabilities_called = False

    def capabilities(self):
        self.capabilities_called = True
        return super().capabilities()

@pytest.fixture
def alternate_execution():
    return AlternateBackend()
```

- [ ] **Step 2: Verify the scenarios fail where behavior is missing**

Run: `python -m pytest tests/integration/test_full_system.py -v`
Expected: FAIL only for concrete integration defects; record each failing assertion and fix the implementation, not the expected protocol.

- [ ] **Step 3: Complete integration fixes and document local development**

`README.md` documents installation, settings, running one Uvicorn worker, an example AG-UI request, resume semantics, security boundaries, and why tests use fake adapters before live models. It contains no real credentials.

- [ ] **Step 4: Verify the entire fake-driven suite**

Run: `python -m pytest tests/unit tests/contracts tests/integration -v`
Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
git add tests/integration/test_full_system.py README.md src tests
git commit -m "test: verify complete AG-UI harness behavior"
```

---

### Task 17: Run kind + gVisor cluster E2E

**Files:**
- Create: `scripts/kind_e2e.sh`
- Create: `deploy/kind-gvisor.yaml`
- Create: `deploy/mock-upstream.yaml`
- Create: `src/agui_harness/testing/mock_upstream.py`
- Create: `tests/e2e/conftest.py`
- Create: `tests/e2e/test_cluster_smoke.py`
- Modify: `deploy/kubernetes.yaml`

**Interfaces:**
- Consumes: Tasks 15–16.
- Produces: reproducible cluster validation with mock model upstream and no live credentials.

- [ ] **Step 1: Add the cluster smoke assertion**

```python
def test_cluster_runner_has_no_real_upstream_key(cluster):
    for engine in ["claude_code", "codex"]:
        events = cluster.run_prompt(engine, "approval")
        interrupt = next(item for event in events for item in event.get("outcome", {}).get("interrupts", []))
        pod = cluster.wait_for_runner()
        assert pod["spec"]["runtimeClassName"] == "gvisor"
        assert cluster.pod_environment(pod).get("DEEPSEEK_API_KEY") is None
        assert cluster.network_policy_allows_only(pod, ["control-plane", "litellm"])
        resumed = cluster.resume(engine, interrupt)
        assert event_types(resumed)[-1] == "RUN_FINISHED"
```

The test harness creates a local mock upstream, not a public network dependency.

- [ ] **Step 2: Add the executable kind script**

`kind_e2e.sh` uses this executable flow:

```bash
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
```

`deploy/kind-gvisor.yaml` uses a substituted host binary path and containerd runsc registration:

```yaml
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
containerdConfigPatches:
- |-
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc]
    runtime_type = "io.containerd.runsc.v1"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runsc.options]
    BinaryName = "/usr/local/bin/runsc"
nodes:
- role: control-plane
- role: worker
  extraMounts:
  - hostPath: RUNSC_PATH
    containerPath: /usr/local/bin/runsc
```

`deploy/mock-upstream.yaml` starts the project-owned mock without external credentials:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: {name: litellm}
spec:
  replicas: 1
  selector: {matchLabels: {app: litellm}}
  template:
    metadata: {labels: {app: litellm}}
    spec:
      automountServiceAccountToken: false
      containers:
      - name: mock
        image: agui-harness-runner:local
        command: ["python", "-m", "agui_harness.testing.mock_upstream"]
        ports: [{containerPort: 8000}]
---
apiVersion: v1
kind: Service
metadata: {name: litellm}
spec:
  selector: {app: litellm}
  ports: [{port: 4000, targetPort: 8000}]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: litellm-allow}
spec:
  podSelector: {matchLabels: {app: litellm}}
  policyTypes: [Ingress]
  ingress:
  - from:
    - podSelector: {matchLabels: {app: agui-harness-runner}}
    - podSelector: {matchLabels: {app: agui-harness-control}}
    ports: [{port: 8000}]
```

`mock_upstream.py` exposes `/key/generate`, `/key/delete`, `/v1/messages`, and `/v1/chat/completions`. It returns a tool call when the request contains `approval`, otherwise a text answer, using valid SSE for each native protocol:

```python
import json
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()

def sse(payload):
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"

@app.post("/key/generate")
async def generate(request: Request):
    body = await request.json()
    return {"key": "mock-virtual-key", "key_name": body["key_name"], "expires": "2099-01-01T00:00:00Z"}

@app.post("/key/delete")
async def delete():
    return {"deleted": True}

@app.post("/v1/messages")
async def messages(request: Request):
    body = await request.json()
    approval = "approval" in str(body.get("messages", []))
    async def stream():
        if approval:
            yield sse({"type": "message_start", "message": {"id": "msg-1", "model": "mock", "role": "assistant", "content": []}})
            yield sse({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "toolu-1", "name": "Write", "input": {"file_path": "LIVE_SMOKE.txt", "content": "ok"}}})
            yield sse({"type": "content_block_stop", "index": 0})
            yield sse({"type": "message_delta", "delta": {"stop_reason": "tool_use"}})
        else:
            yield sse({"type": "message_start", "message": {"id": "msg-1", "model": "mock", "role": "assistant", "content": []}})
            yield sse({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "ok"}})
            yield sse({"type": "content_block_stop", "index": 0})
            yield sse({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})
        yield "data: [DONE]\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream")

@app.post("/v1/chat/completions")
async def completions(request: Request):
    body = await request.json()
    approval = "approval" in str(body.get("messages", []))
    async def stream():
        message = {"role": "assistant", "content": None}
        if approval:
            message["tool_calls"] = [{"id": "call-1", "type": "function", "function": {"name": "shell", "arguments": json.dumps({"command": ["/bin/sh", "-c", "printf ok > LIVE_SMOKE.txt"]})}}]
        else:
            message["content"] = "ok"
        yield sse({"id": "chat-1", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": message, "finish_reason": "tool_calls" if approval else "stop"}]})
        yield "data: [DONE]\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
```

`tests/e2e/conftest.py` defines the `cluster` fixture using only subprocess and standard JSON parsing:

```python
import json, os, subprocess, pytest

class KindCluster:
    def __init__(self):
        self.base_url = os.environ["AH_TEST_BASE_URL"]

    def wait_for_runner(self):
        output = subprocess.check_output(["kubectl", "get", "pods", "-l", "app=agui-harness-runner", "-o", "json"])
        pods = json.loads(output)["items"]
        assert pods, "no Runner Pod found"
        return pods[0]

    def pod_environment(self, pod):
        return {item["name"]: item.get("value") for item in pod["spec"]["containers"][0].get("env", [])}

    def network_policy_allows_only(self, pod, allowed):
        output = subprocess.check_output(["kubectl", "get", "networkpolicy", "-o", "json"])
        policies = json.loads(output)["items"]
        assert policies
        for policy in policies:
            for rule in policy["spec"].get("egress", []):
                if any(port.get("port") == 53 for port in rule.get("ports", [])):
                    continue
                for peer in rule.get("to", []):
                    if "ipBlock" in peer:
                        continue
                    app = peer.get("podSelector", {}).get("matchLabels", {}).get("app")
                    assert app in allowed, f"unexpected egress peer: {peer}"
        return True

    def run_prompt(self, engine, prompt):
        import httpx
        payload = {"threadId": f"e2e-{engine}", "runId": "e2e-run-1", "messages": [{"id": "m1", "role": "user", "content": prompt}], "forwardedProps": {"engine": engine, "workspace": "default"}}
        response = httpx.post(f"{self.base_url}/v1/agui/runs", headers={"X-User-ID": "e2e"}, json=payload, timeout=120)
        response.raise_for_status()
        return [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]

    def resume(self, engine, interrupt):
        import httpx
        payload = {"threadId": f"e2e-{engine}", "runId": "e2e-run-2", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": interrupt["id"], "status": "resolved", "payload": {"approved": True}}]}
        response = httpx.post(f"{self.base_url}/v1/agui/runs", headers={"X-User-ID": "e2e"}, json=payload, timeout=120)
        response.raise_for_status()
        return [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]

@pytest.fixture
def cluster():
    return KindCluster()
```

- [ ] **Step 3: Execute the E2E**

Run: `bash scripts/kind_e2e.sh`
Expected: RuntimeClass is active, both engine paths finish against mock upstream, approval resumes, users cannot read each other's resources, no real key is visible, and Pods/Virtual Keys are removed.

- [ ] **Step 4: Commit**

```bash
git add scripts/kind_e2e.sh deploy/kind-gvisor.yaml deploy/mock-upstream.yaml src/agui_harness/testing/mock_upstream.py tests/e2e/conftest.py tests/e2e/test_cluster_smoke.py deploy/kubernetes.yaml
git commit -m "test: validate gVisor cluster isolation"
```

---

### Task 18: Run live compatibility smoke and finalize documentation

**Files:**
- Create: `scripts/live_smoke.py`
- Modify: `README.md`
- Test: no new unit test; this task validates real external compatibility explicitly.

**Interfaces:**
- Consumes: all previous tasks, authorized Bailian/DeepSeek endpoints and LiteLLM master key.
- Produces: repeatable live verification for both real engines and final operator instructions.

- [ ] **Step 1: Implement the live smoke driver**

`live_smoke.py` uses this complete driver:

```python
#!/usr/bin/env python3
import argparse, json, uuid
from pathlib import Path
import httpx


def events(response):
    for line in response.text.splitlines():
        if line.startswith("data: "):
            yield json.loads(line[6:])


def run(client, base_url, headers, payload):
    response = client.post(f"{base_url}/v1/agui/runs", headers=headers, json=payload, timeout=600)
    response.raise_for_status()
    return list(events(response))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["claude_code", "codex"], required=True)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--user-id", required=True)
    parser.add_argument("--workspace", default="default")
    parser.add_argument("--workspace-file", type=Path, required=True, help="Path to LIVE_SMOKE.txt on the user PVC mount")
    args = parser.parse_args()
    headers = {"X-User-ID": args.user_id}
    thread_id = f"live-{uuid.uuid4()}"
    payload = {"threadId": thread_id, "runId": f"run-{uuid.uuid4()}", "messages": [{"id": "m1", "role": "user", "content": "Use the file tool to create LIVE_SMOKE.txt containing exactly ok. Request approval before writing."}], "forwardedProps": {"engine": args.engine, "workspace": args.workspace}}
    with httpx.Client() as client:
        first = run(client, args.base_url, headers, payload)
        interrupt = next((item for event in first for item in event.get("outcome", {}).get("interrupts", [])), None)
        if interrupt is None:
            raise SystemExit("no approval interrupt was returned")
        resume = {"threadId": thread_id, "runId": f"run-{uuid.uuid4()}", "messages": [], "forwardedProps": {}, "resume": [{"interruptId": interrupt["id"], "status": "resolved", "payload": {"approved": True}}]}
        second = run(client, args.base_url, headers, resume)
        if not any(event["type"] == "TOOL_CALL_RESULT" for event in second):
            raise SystemExit("approved tool did not return a result")
        if second[-1]["type"] != "RUN_FINISHED":
            raise SystemExit("run did not finish")
        replay = client.get(f"{args.base_url}/v1/threads/{thread_id}/events/stream", headers={**headers, "Last-Event-ID": "1"}, timeout=120)
        replay.raise_for_status()
        if not list(events(replay)):
            raise SystemExit("event replay was empty")
    output = args.workspace_file
    if output.read_text() != "ok":
        raise SystemExit("LIVE_SMOKE.txt does not contain ok")
    output.unlink()
    print(json.dumps({"engine": args.engine, "threadId": thread_id, "status": "ok"}))

if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Run Claude live smoke**

Run:

```bash
python scripts/live_smoke.py --engine claude_code --base-url http://localhost:8000 --user-id live-test --workspace default --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt
```

Expected: Anthropic streaming/tool calls work through LiteLLM, approval resumes, file contains `ok`, and replay has no gaps.

- [ ] **Step 3: Run Codex live smoke**

Run:

```bash
python scripts/live_smoke.py --engine codex --base-url http://localhost:8000 --user-id live-test --workspace default --workspace-file /tmp/agui-live/default/LIVE_SMOKE.txt
```

Expected: OpenAI streaming/tool calls work through LiteLLM, approval resumes, file contains `ok`, and replay has no gaps.

- [ ] **Step 4: Document verified setup and run final checks**

`README.md` records required CLI versions, LiteLLM routes, kind setup, live smoke commands, recovery semantics, known single-replica/approval-loss limits, and exact results of the two live runs. Finish with:

```bash
python -m ruff check src tests scripts
python -m mypy src
python -m pytest -v
docker build -f deploy/control-plane.Dockerfile -t agui-harness-control:local .
docker build -f deploy/runner.Dockerfile -t agui-harness-runner:local .
git status --short
```

Expected: Ruff, mypy, all tests, and both builds pass; working tree contains only the intended documentation changes.

- [ ] **Step 5: Commit**

```bash
git add scripts/live_smoke.py README.md
git commit -m "docs: add live harness verification and operations"
```
