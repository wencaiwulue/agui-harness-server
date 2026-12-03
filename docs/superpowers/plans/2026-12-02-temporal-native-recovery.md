# Temporal-Native Approval Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make approval recovery independent of the original Worker and provide replaceable Claude/Codex Harness and Kubernetes gVisor Sandbox adapters.

**Architecture:** A Temporal Workflow per Session serializes events while PostgreSQL owns all durable facts. Each Turn Activity constructs a fresh Harness through a factory, commits complete native messages before public events, closes the process at approval, and resumes from a persisted checkpoint. A central ToolExecutor owns idempotency and outcome certainty; a complete SandboxProvider port hides Kubernetes.

**Tech Stack:** Python 3.11+, FastAPI, Pydantic v2, SQLAlchemy 2 async, PostgreSQL, Temporal, Claude Agent SDK 0.2.182, Codex app-server, Kubernetes, gVisor, pytest/pytest-asyncio, Ruff, mypy.

## Global Constraints

- An approval can be resolved successfully after the original Worker has permanently disappeared.
- A resume never depends on process affinity, an SDK Future, or an in-memory driver registry.
- Claude and Codex implement the same Harness contract and contract tests.
- Kubernetes gVisor is the only production Sandbox implementation in this version, but its adapter is replaceable through a complete provider interface.
- Every committed fact survives Worker loss with RPO=0; Worker recovery completes within 60 seconds.
- A ToolCall is never executed before its preparation and native tool-use boundary are committed.
- A committed tool result is never re-executed during recovery.
- A lost mutating execution returns `EXECUTION_UNKNOWN`; it is never automatically replayed.
- No model credential, runner token, or webhook secret enters Temporal payloads, Session entries, AG-UI events, or application logs.
- Use TDD for every behavior: write the focused failing test, observe the expected failure, implement the smallest passing change, rerun, then commit.
- No old-data migration or dual old/new production mode. Existing databases and PVCs are never automatically deleted.
- Do not add local Docker, local-process, or public remote HTTP Sandbox implementations.

## File map

```text
src/agui_harness/
  domain.py                       # TurnCommand, HarnessContext, ToolCall/result, leases/handles
  ports/harness.py               # HarnessFactory and HarnessDriver
  ports/session.py               # transaction-oriented SessionStore protocol
  ports/workspace.py             # acquire/renew/release WorkspaceProvider
  ports/sandbox.py               # SandboxProvider lifecycle
  store/models.py                # generation/execution tokens, ToolCall and lease rows
  store/postgres.py              # atomic transitions and recovery-boundary reads
  session/postgres.py            # native transcript fencing and direct/mirror merging
  tools/executor.py              # ToolCall state machine and idempotency
  harness/factory.py             # engine-to-driver factory
  harness/native_claude.py       # Claude prompt/CONTINUE adapter
  runner/drivers/codex.py        # Codex prompt/CONTINUE adapter
  sandbox/provider.py            # provider lifecycle base adapter
  execution/kubernetes_sandbox.py # gVisor provider adapter
  temporal/activities.py         # Turn Activity recovery and execution
  temporal/workflows.py          # Session event serialization and waiting
  temporal/services.py           # dependency bundle without process ownership
  core/bootstrap.py              # production dependency injection
  core/run_service.py            # remove execution_for/drivers correctness dependency
  api/routes.py                  # re-enable Codex through the common contract
  runner/drivers/claude_code.py  # remove pending-Future resume requirement
  harness/lazy_sandbox.py        # remove direct HttpSandbox construction
  sandbox/service.py             # use injected durable result/idempotency port
tests/
  unit/test_execution_fencing.py
  unit/test_approval_transactions.py
  unit/test_tool_executor.py
  unit/test_harness_contract.py
  unit/test_sandbox_provider.py
  contracts/test_claude_recovery.py
  contracts/test_codex_recovery.py
  integration/test_worker_recovery.py
  integration/test_native_session_store_postgres.py
  e2e/test_cluster_smoke.py
```

---

### Task 1: Add shared Turn, Harness, ToolCall, lease, and Sandbox types

**Files:**
- Modify: `src/agui_harness/domain.py`
- Create: `src/agui_harness/ports/harness.py`
- Create: `src/agui_harness/ports/sandbox.py`
- Test: `tests/unit/test_execution_fencing.py`

**Interfaces:**
- Consumes: existing `Engine`, `CredentialLease`, `HarnessError`.
- Produces: `TurnKind`, `TurnCommand`, `HarnessContext`, `ToolCall`, `ToolResult`, `WorkspaceLease`, `SandboxHandle`, `HarnessDriver`, `HarnessFactory`, and `SandboxProvider` for all later tasks.

- [ ] **Step 1: Write the failing type test**

```python
from agui_harness.domain import TurnCommand, TurnKind, WorkspaceLease


def test_continue_command_and_lease_carry_execution_fence():
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="native-1", generation=2, execution_token="attempt-2",
    )
    lease = WorkspaceLease("alice", "alice:default", "pvc-alice", 2, "attempt-2")
    assert command.kind.value == "continue"
    assert command.native_session_ref == "native-1"
    assert lease.generation == 2
    assert lease.execution_token == "attempt-2"
```

- [ ] **Step 2: Verify the test fails**

Run: `.venv/bin/python -m pytest tests/unit/test_execution_fencing.py -v`
Expected: FAIL because `TurnCommand`, `TurnKind`, and `WorkspaceLease` do not exist.

- [ ] **Step 3: Add the exact shared types**

Append to `domain.py`:

```python
class TurnKind(str, Enum):
    PROMPT = "prompt"
    CONTINUE = "continue"


@dataclass(frozen=True)
class TurnCommand:
    session_id: str
    turn_id: str
    kind: TurnKind
    prompt: str = ""
    native_session_ref: str | None = None
    generation: int = 0
    execution_token: str = ""


@dataclass(frozen=True)
class HarnessContext:
    tenant_id: str
    session_id: str
    engine: Engine
    model: str | None
    workspace_path: str
    home_path: str
    pvc_name: str
    native_session_ref: str | None
    generation: int
    execution_token: str


@dataclass(frozen=True)
class ToolCall:
    id: str
    session_id: str
    turn_id: str
    name: str
    input: dict[str, Any]
    idempotency_key: str
    mutating: bool


@dataclass(frozen=True)
class ToolResult:
    content: dict[str, Any]
    is_error: bool = False


@dataclass(frozen=True)
class WorkspaceLease:
    user_id: str
    workspace_id: str
    pvc_name: str
    generation: int
    execution_token: str


@dataclass(frozen=True)
class SandboxHandle:
    id: str
    endpoint: str
    token: str
    workspace_lease: WorkspaceLease
```

Create `ports/harness.py` with the `HarnessDriver.run/cancel/close` and `HarnessFactory.create` signatures copied verbatim from the approved spec. Create `ports/sandbox.py` with `SandboxProvider.provision/execute/cancel/destroy` signatures copied verbatim from the spec.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/unit/test_execution_fencing.py -v && .venv/bin/python -m ruff check src/agui_harness/domain.py src/agui_harness/ports && .venv/bin/python -m mypy src`
Expected: 1 PASS, Ruff and mypy clean.

Commit:

```bash
git add src/agui_harness/domain.py src/agui_harness/ports/harness.py src/agui_harness/ports/sandbox.py tests/unit/test_execution_fencing.py
git commit -m "feat: add fenced native execution value objects"
```

---

### Task 2: Persist generation, execution attempts, ToolCalls, and workspace leases

**Files:**
- Modify: `src/agui_harness/store/models.py`
- Create: `src/agui_harness/ports/session.py`
- Modify: `src/agui_harness/store/postgres.py`
- Test: `tests/unit/test_execution_fencing.py`
- Test: `tests/integration/test_native_session_store_postgres.py`
- Modify: `tests/conftest.py`

**Interfaces:**
- Consumes: Task 1 value objects.
- Produces: `SessionStore.begin_turn`, `allocate_execution_token`, `assert_current_execution`, and `read_recovery_boundary`.

- [ ] **Step 1: Add a failing real-PostgreSQL fencing test**

Append to `tests/integration/test_native_session_store_postgres.py`:

```python
from agui_harness.domain import RunKind


@pytest.mark.asyncio
async def test_stale_execution_token_is_rejected(store):
    run = await store.begin_turn("run-1", "thread-1", RunKind.PROMPT, "hash-1")
    first = await store.allocate_execution_token(run.id)
    await store.assert_current_execution(run.id, first)
    second = await store.allocate_execution_token(run.id)
    with pytest.raises(HarnessError) as error:
        await store.assert_current_execution(run.id, first)
    assert error.value.code == "FENCED"
    await store.assert_current_execution(run.id, second)
```

Add `HarnessError` to the file imports.

- [ ] **Step 2: Verify failure**

Run: `AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py::test_stale_execution_token_is_rejected -v`
Expected: FAIL because the methods are absent.

- [ ] **Step 3: Add schema and conditional transitions**

Add to `RunRow`:

```python
generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
execution_token: Mapped[str | None] = mapped_column(String, nullable=True)
native_session_ref: Mapped[str | None] = mapped_column(String, nullable=True)
```

Create `ToolCallRow` with primary key `(session_id, id)`, plus `turn_id`, `name`, `input_json`, `idempotency_key`, `mutating`, `status`, `result_json`, `generation`, and `execution_token`. Create `WorkspaceLeaseRow` keyed by `(user_id, workspace_id)` with `pvc_name`, `generation`, and `execution_token`.

Move the existing `postgres_url` fixture from `test_native_session_store_postgres.py` to `tests/conftest.py` unchanged, so Worker-recovery tests can reuse the same real PostgreSQL container lifecycle. Keep the `AH_RUN_POSTGRES_TESTS=1` guard on PostgreSQL tests.

Create `ports/session.py` with a `SessionStore` Protocol containing the methods shown above and the transaction methods used by Tasks 3 and 4. Implement token allocation using `UPDATE runs SET execution_token=:new WHERE id=:id` and current-token checks using `SELECT ... WHERE id=:id AND execution_token=:token`; missing rows and mismatches both raise `HarnessError("FENCED", "stale execution", 409)`.

- [ ] **Step 4: Verify and commit**

Run: `AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py -q && .venv/bin/python -m ruff check src/agui_harness/store src/agui_harness/ports && .venv/bin/python -m mypy src`
Expected: all PostgreSQL tests PASS, static checks clean.

Commit:

```bash
git add src/agui_harness/store src/agui_harness/ports/session.py tests/unit/test_execution_fencing.py tests/integration/test_native_session_store_postgres.py
git commit -m "feat: fence native execution attempts in PostgreSQL"
```

---

### Task 3: Make approval and resume atomic checkpoints

**Files:**
- Create: `src/agui_harness/ports/session.py` additions from Task 2
- Modify: `src/agui_harness/store/postgres.py`
- Test: `tests/unit/test_approval_transactions.py`
- Test: `tests/integration/test_native_session_store_postgres.py`

**Interfaces:**
- Consumes: `InterruptStatus`, `RunStatus`, Task 2 fencing.
- Produces: `request_approval(...)` and `resolve_interrupts_and_create_turn(...)`; both include native session reference, generation, execution token, public events, and Run/Turn status.

- [ ] **Step 1: Write failing atomicity and duplicate-resume tests**

```python
from agui_harness.domain import ApprovalDecision, RunKind, RunStatus


@pytest.mark.asyncio
async def test_approval_checkpoint_is_visible_as_one_transaction(store):
    run = await store.begin_turn("run-1", "thread-1", RunKind.PROMPT, "hash-1")
    token = await store.allocate_execution_token(run.id)
    event = {"type": "RUN_FINISHED", "threadId": "thread-1", "runId": run.id,
             "outcome": {"type": "interrupt", "interrupts": [{"id": "i1"}]}}
    await store.request_approval(
        run.id, "native-1", "tool-1", "bash", {"command": "pwd"}, True,
        "i1", token, [event],
    )
    interrupted = await store.get_run(run.id)
    assert interrupted.status == RunStatus.INTERRUPTED
    assert interrupted.native_session_ref == "native-1"
    assert (await store.open_interrupts("thread-1"))[0].id == "i1"
    assert (await store.list_events("thread-1"))[-1].payload == event


@pytest.mark.asyncio
async def test_resume_resolution_and_turn_creation_are_idempotent(store):
    # Calling the same resume twice must return the same Run and never reopen i1.
    run = await store.begin_turn("run-1", "thread-1", RunKind.PROMPT, "hash-1")
    token = await store.allocate_execution_token(run.id)
    await store.request_approval(run.id, "native-1", "tool-1", "bash", {"command": "pwd"}, True, "i1", token, [])
    first = await store.resolve_interrupts_and_create_turn(
        "thread-1", "run-2", RunKind.RESUME, "hash-2", token,
        [ApprovalDecision("i1", "resolved", True)],
    )
    second = await store.resolve_interrupts_and_create_turn(
        "thread-1", "run-2", RunKind.RESUME, "hash-2", token,
        [ApprovalDecision("i1", "resolved", True)],
    )
    assert first.id == second.id
    assert await store.open_interrupts("thread-1") == []
```

- [ ] **Step 2: Verify failure**

Run: `AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py -k 'approval_checkpoint or idempotent' -v`
Expected: FAIL because the methods are absent.

- [ ] **Step 3: Implement transaction bodies**

Use one `async with AsyncSession(self.engine) as session, session.begin()` per method. `request_approval` must validate the current execution token, update native reference, insert ToolCall and OPEN interrupt, set `INTERRUPTED`, and append events using the existing per-thread sequence allocator. `resolve_interrupts_and_create_turn` accepts `decisions: list[ApprovalDecision]`; it must lock all OPEN interrupts for the Thread, validate that every OPEN ID is resolved exactly once, create or hash-check the resume Run, persist each decision as the interrupt response, increment generation, and return the existing Run when the same ID/hash is already present.

- [ ] **Step 4: Verify and commit**

Run: `AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py -q && .venv/bin/python -m pytest tests/unit/test_approval_transactions.py -q`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/store src/agui_harness/ports/session.py tests/unit/test_approval_transactions.py tests/integration/test_native_session_store_postgres.py
git commit -m "feat: commit approvals and resumes atomically"
```

---

### Task 4: Implement durable ToolExecutor idempotency and outcome certainty

**Files:**
- Create: `src/agui_harness/tools/executor.py`
- Create: `src/agui_harness/tools/__init__.py`
- Test: `tests/unit/test_tool_executor.py`

**Interfaces:**
- Consumes: Task 1 `ToolCall`/`ToolResult`, Task 2 store, Task 5 `SandboxProvider`.
- Produces: `ToolExecutor.execute(call, lease, handle) -> ToolResult`, with states `PREPARED`, `APPROVAL_REQUIRED`, `DISPATCHED`, `SUCCEEDED`, `FAILED`, `DENIED`, `UNKNOWN`.

- [ ] **Step 1: Write failing duplicate and mutating-loss tests**

```python
from types import SimpleNamespace

import pytest

from agui_harness.domain import ToolCall, ToolResult
from agui_harness.errors import HarnessError
from agui_harness.tools.executor import ToolExecutor


class Provider:
    def __init__(self):
        self.calls = 0

    async def execute(self, handle, call):
        self.calls += 1
        return ToolResult({"content": [{"type": "text", "text": "ok"}]})


def make_call(mutating=False):
    return ToolCall(
        id="call-1", session_id="s1", turn_id="t1", name="read",
        input={"file_path": "a.txt"}, idempotency_key="s1:call-1",
        mutating=mutating,
    )
```

Use this in-memory store fixture in the same test file:

```python
class Store:
    def __init__(self):
        self.rows = {}

    async def get_tool_call(self, session_id, call_id):
        return self.rows.get((session_id, call_id))

    async def begin_tool_execution(self, call, token):
        current = self.rows.get((call.session_id, call.id))
        if current is not None and current["status"] == "SUCCEEDED":
            return current["result"]
        if current is not None and current["status"] == "DISPATCHED" and call.mutating:
            raise HarnessError("EXECUTION_UNKNOWN", "tool outcome is unknown", 409)
        self.rows[(call.session_id, call.id)] = {"status": "DISPATCHED"}
        return None

    async def commit_tool_result(self, call, result, token):
        self.rows[(call.session_id, call.id)] = {"status": "SUCCEEDED", "result": result}


@pytest.mark.asyncio
async def test_committed_tool_result_never_executes_twice():
    store = Store()
    provider = Provider()
    executor = ToolExecutor(store, provider)
    call = make_call()
    lease = SimpleNamespace(execution_token="attempt-1")
    first = await executor.execute(call, lease, object())
    second = await executor.execute(call, lease, object())
    assert first == second
    assert provider.calls == 1


@pytest.mark.asyncio
async def test_mutating_dispatch_loss_is_unknown_without_replay():
    store = Store()
    call = make_call(mutating=True)
    store.rows[(call.session_id, call.id)] = {"status": "DISPATCHED"}
    provider = Provider()
    executor = ToolExecutor(store, provider)
    lease = SimpleNamespace(execution_token="attempt-2")
    with pytest.raises(HarnessError) as error:
        await executor.execute(call, lease, object())
    assert error.value.code == "EXECUTION_UNKNOWN"
    assert provider.calls == 0

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/unit/test_tool_executor.py -v`
Expected: FAIL because `ToolExecutor` is absent.

- [ ] **Step 3: Implement the minimal executor**

```python
class ToolExecutor:
    def __init__(self, store, provider):
        self.store = store
        self.provider = provider

    async def execute(self, call, lease, handle):
        existing = await self.store.get_tool_call(call.session_id, call.id)
        if existing is not None and existing["status"] == "SUCCEEDED":
            return existing["result"]
        await self.store.begin_tool_execution(call, lease.execution_token)
        try:
            result = await self.provider.execute(handle, call)
        except Exception as error:
            if call.mutating:
                await self.store.mark_tool_unknown(call, lease.execution_token)
                raise HarnessError("EXECUTION_UNKNOWN", "tool outcome is unknown", 409) from error
            raise HarnessError("SANDBOX_UNAVAILABLE", "read-only tool failed safely", 503) from error
        await self.store.commit_tool_result(call, result, lease.execution_token)
        return result
```

Add `mark_tool_unknown` to the SessionStore port and in-memory fixture. Ensure read-only provider failures may be retried without marking `UNKNOWN`.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/unit/test_tool_executor.py -v && .venv/bin/python -m ruff check src/agui_harness/tools && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/tools tests/unit/test_tool_executor.py src/agui_harness/ports/session.py
git commit -m "feat: add durable idempotent tool executor"
```

---

### Task 5: Complete WorkspaceProvider and SandboxProvider contracts

**Files:**
- Modify: `src/agui_harness/ports/workspace.py`
- Create: `src/agui_harness/sandbox/provider.py`
- Modify: `src/agui_harness/execution/kubernetes_sandbox.py`
- Modify: `src/agui_harness/harness/lazy_sandbox.py`
- Modify: `src/agui_harness/sandbox/service.py`
- Test: `tests/unit/test_sandbox_provider.py`

**Interfaces:**
- Consumes: Task 1 `WorkspaceLease`, `SandboxHandle`, and `SandboxProvider`.
- Produces: `WorkspaceProvider.acquire/renew/release`, a provider adapter used by `LazySandbox`, and a durable result-store port for SandboxService.

- [ ] **Step 1: Write failing contract tests**

Add this concrete provider test:

```python
import pytest

from agui_harness.domain import WorkspaceLease
from agui_harness.execution.kubernetes_sandbox import KubernetesSandboxBackend
from agui_harness.testing.fakes import FakeKubernetesClient


@pytest.mark.asyncio
async def test_gvisor_provider_uses_lease_and_cleans_up_idempotently():
    backend = KubernetesSandboxBackend(k8s=FakeKubernetesClient(), namespace="test")
    lease = WorkspaceLease("alice", "alice:default", "pvc-alice", 3, "attempt-4")
    handle = await backend.provision(lease)
    pod = backend.k8s.created_pods[0]
    assert pod.spec.runtime_class_name == "gvisor"
    assert pod.spec.automount_service_account_token is False
    environment = {item.name: item.value for item in pod.spec.containers[0].env}
    assert environment["AH_FENCING_GENERATION"] == "3"
    assert environment["AH_EXECUTION_TOKEN"] == "attempt-4"
    assert "UPSTREAM_TOKEN" not in environment
    await backend.destroy(handle)
    await backend.destroy(handle)
    assert backend.k8s.deleted.count(handle.id) == 1
```

Also assert that `LazySandbox` has no `HttpSandbox` import and that `SandboxService` consults an injected result store before executing a duplicate call.

Use a fake provider with recorded calls and a fake `HttpSandbox` factory injected into `LazySandbox`; do not contact Kubernetes.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/unit/test_sandbox_provider.py -v`
Expected: FAIL because the new lifecycle methods and injected result store are absent.

- [ ] **Step 3: Implement ports and adapter changes**

Add to `WorkspaceProvider`:

```python
async def acquire(self, user_id: str, name: str, generation: int, execution_token: str) -> WorkspaceLease: ...
async def renew(self, lease: WorkspaceLease, execution_token: str) -> WorkspaceLease: ...
async def release(self, lease: WorkspaceLease) -> None: ...
```

Make `KubernetesSandboxBackend` implement `SandboxProvider`. Move HTTP execution into a separate adapter that accepts `SandboxHandle`; `LazySandbox` must use `provider.provision` and that adapter, with no direct `HttpSandbox` import.

Add to `SandboxService.__init__`:

```python
def __init__(self, workspace: Path, *, result_store=None, **limits):
    self.result_store = result_store
```

On execute, query `result_store.get(idempotency_key)` first and store completed results with `result_store.put(idempotency_key, result)`. The default in-memory adapter remains test-only and is not authoritative for recovery.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/unit/test_sandbox_provider.py tests/unit/test_sandbox_service.py -q && .venv/bin/python -m ruff check src/agui_harness && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/ports src/agui_harness/sandbox src/agui_harness/execution/kubernetes_sandbox.py src/agui_harness/harness/lazy_sandbox.py tests/unit/test_sandbox_provider.py tests/unit/test_sandbox_service.py
git commit -m "feat: complete replaceable workspace and sandbox ports"
```

---

### Task 6: Refactor Claude to the shared Harness contract

**Files:**
- Create: `src/agui_harness/harness/factory.py`
- Modify: `src/agui_harness/harness/native_claude.py`
- Modify: `src/agui_harness/runner/drivers/claude_code.py`
- Modify: `src/agui_harness/session/postgres.py`
- Test: `tests/contracts/test_claude_recovery.py`
- Test: `tests/unit/test_harness_contract.py`
- Test: `tests/integration/test_native_session_store_postgres.py`

**Interfaces:**
- Consumes: Task 1 Harness types, existing `PostgresSessionStore`, and `HarnessError`.
- Produces: `ClaudeHarnessFactory` and Claude `run(TurnCommand)` supporting `PROMPT` and `CONTINUE` without resolving old Futures.

- [ ] **Step 1: Write failing Claude checkpoint tests**

Use the existing fake Claude client and a fake SessionStore. Assert:

```python
@pytest.mark.asyncio
async def test_claude_continue_uses_persisted_checkpoint_without_duplicate_prompt(claude_driver, fake_claude_client):
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="native-1", generation=2, execution_token="attempt-2",
    )
    events = [event async for event in claude_driver.run(command)]
    assert fake_claude_client.options["resume"] == "native-1"
    assert fake_claude_client.queries == []
    assert events[-1].kind == "completed"
```

Add a second test asserting that `PROMPT` writes `native_session_ref` before the first model call and that a mirror/commit error prevents Sandbox execution.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/contracts/test_claude_recovery.py -v`
Expected: FAIL because `run(TurnCommand)` and the new checkpoint behavior are absent.

- [ ] **Step 3: Implement the adapter**

Create `HarnessFactory` in `harness/factory.py` and return `NativeClaudeDriver` for `Engine.CLAUDE_CODE`. In `NativeClaudeDriver`, map `TurnCommand` to `StartRunCommand` for `PROMPT`; for `CONTINUE`, construct options with `resume=command.native_session_ref`, load persisted transcript, and do not call `client.query` with the original prompt. Convert all messages to complete native entries before public conversion, keep subagents in their native subpaths, and close the process at approval. Remove pending-Future resume as a correctness dependency from the base Claude driver. Preserve `PostgresSessionStore`'s same-UUID recursive merge so direct and mirrored entries enrich each other in either arrival order without dropping mixed content; keep the existing real-PostgreSQL merge tests enabled.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/contracts/test_claude_recovery.py tests/contracts/test_claude_driver.py tests/unit/test_native_execution.py -q && .venv/bin/python -m ruff check src/agui_harness/harness src/agui_harness/runner/drivers/claude_code.py && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/harness src/agui_harness/runner/drivers/claude_code.py tests/contracts/test_claude_recovery.py tests/contracts/test_claude_driver.py tests/unit/test_native_execution.py
git commit -m "feat: make Claude harness recover from durable checkpoints"
```

---

### Task 7: Refactor Codex to the same Harness contract

**Files:**
- Modify: `src/agui_harness/harness/factory.py`
- Modify: `src/agui_harness/runner/drivers/codex.py`
- Test: `tests/contracts/test_codex_recovery.py`
- Test: `tests/unit/test_harness_contract.py`

**Interfaces:**
- Consumes: Task 6 factory and contract suite.
- Produces: `CodexHarnessFactory` and Codex `run(TurnCommand)` with `thread/resume` CONTINUE semantics and no old JSON-RPC approval dependency.

- [ ] **Step 1: Write failing Codex checkpoint tests**

Use the existing fake JSON-RPC process and add this test:

```python
@pytest.mark.asyncio
async def test_codex_continue_resumes_thread_without_replaying_prompt(codex_driver, fake_jsonrpc):
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="thread-native-1", generation=2, execution_token="attempt-2",
    )
    events = [event async for event in codex_driver.run(command)]
    methods = [request["method"] for request in fake_jsonrpc.requests]
    assert methods[0] == "initialize"
    assert "thread/resume" in methods
    resume = next(request for request in fake_jsonrpc.requests if request["method"] == "thread/resume")
    assert resume["params"]["threadId"] == "thread-native-1"
    turns = [request for request in fake_jsonrpc.requests if request["method"] == "turn/start"]
    assert all("original prompt" not in str(turn["params"]) for turn in turns)
    assert events[-1].kind == "completed"
```

Add a factory test asserting `HarnessFactory.create` returns Claude and Codex adapters for their respective engines and raises `INVALID_ENGINE` for an unknown enum value.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/contracts/test_codex_recovery.py -v`
Expected: FAIL because Codex does not implement the shared `run` contract.

- [ ] **Step 3: Implement Codex adapter behavior**

Register Codex in `HarnessFactory`. Map `PROMPT` to `thread/start` + `turn/start` and CONTINUE to `thread/resume` followed by a new turn containing only the committed continuation input. Convert approval notifications into domain approval events, persist native thread/turn references, and never look up a historical JSON-RPC request ID as a prerequisite for recovery. Keep provider configuration and secrets inside the Codex process adapter.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/contracts/test_codex_recovery.py tests/contracts/test_codex_driver.py tests/unit/test_harness_contract.py -q && .venv/bin/python -m ruff check src/agui_harness/runner/drivers/codex.py src/agui_harness/harness && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/harness/factory.py src/agui_harness/runner/drivers/codex.py tests/contracts/test_codex_recovery.py tests/contracts/test_codex_driver.py tests/unit/test_harness_contract.py
git commit -m "feat: add Codex to the recoverable harness contract"
```

---

### Task 8: Replace process-owned execution in Temporal Turn Activity

**Files:**
- Modify: `src/agui_harness/temporal/activities.py`
- Modify: `src/agui_harness/temporal/workflows.py`
- Modify: `src/agui_harness/temporal/services.py`
- Modify: `src/agui_harness/core/run_service.py`
- Test: `tests/integration/test_worker_recovery.py`

**Interfaces:**
- Consumes: Tasks 2-7 store, factory, ToolExecutor, WorkspaceProvider, CredentialBroker.
- Produces: Turn Activity recovery from `read_recovery_boundary`, no process-local execution maps, and approval waiting that survives Worker reassignment.

- [ ] **Step 1: Write failing Worker reassignment test**

Create `tests/integration/test_worker_recovery.py` with this complete test structure:

```python
import asyncio

import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agui_harness.config import Settings
from agui_harness.core.run_service import RunService
from agui_harness.domain import Engine, EngineEvent, RunKind, RunStatus, ToolResult
from agui_harness.harness.factory import HarnessFactory
from agui_harness.store.inbox import InboxStore
from agui_harness.store.postgres import PostgresStore
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.client import dispatch_inbox_event
from agui_harness.temporal.services import configure_services
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.testing.fakes import FakeCredentialBroker
from agui_harness.tools.executor import ToolExecutor
from agui_harness.workspace.pvc import PvcWorkspaceProvider


class FakeDriver:
    def __init__(self, provider):
        self.provider = provider

    async def run(self, command):
        if command.kind.value == "prompt":
            yield EngineEvent("approval_requested", {
                "interrupt_id": "i1", "engine_ref": "tool-1",
                "tool_call": {"id": "tool-1", "name": "write", "input": {"path": "a.txt"}},
            })
        else:
            yield EngineEvent("completed")

    async def cancel(self):
        return None

    async def close(self):
        return None


class FakeFactory:
    def __init__(self, provider):
        self.provider = provider

    def create(self, context, credentials):
        return FakeDriver(self.provider)


class Provider:
    def __init__(self):
        self.calls = 0

    async def execute(self, handle, call):
        self.calls += 1
        return ToolResult({"content": [{"type": "text", "text": "ok"]})


async def wait_until(predicate, timeout=10):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition did not become true")


async def submit(store, client, request):
    event, _ = await store_inbox(store).create_ag_ui_event(
        user_id="alice", thread_id=request["threadId"], run_id=request["runId"],
        event_type="resume" if request.get("resume") else "prompt", raw_request=request,
    )
    await dispatch_inbox_event(client, AgentThreadWorkflow, event, store_inbox(store), "recovery")


def store_inbox(store):
    return InboxStore(store)


@pytest.mark.asyncio
async def test_resume_succeeds_after_original_worker_is_gone(postgres_url):
    store = PostgresStore(postgres_url)
    await store.migrate()
    await store.create_thread("thread-recovery", "alice", "alice:default", Engine.CLAUDE_CODE, None)
    provider = Provider()
    try:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            for phase in ("original", "replacement"):
                factory = FakeFactory(provider)
                executor = ToolExecutor(store, provider)
                runs = RunService(
                    store=store, harness_factory=factory, tool_executor=executor,
                    workspace_provider=PvcWorkspaceProvider("ah-test", {}),
                    credentials=FakeCredentialBroker(),
                    settings=Settings(always_on_enabled=True, litellm_master_key="test"),
                )
                configure_services(runs, None, store_inbox(store), env.client, "recovery")
                async with Worker(
                    env.client, task_queue="recovery",
                    workflows=[AgentThreadWorkflow], activities=[execute_turn],
                ):
                    if phase == "original":
                        await submit(store, env.client, {
                            "threadId": "thread-recovery", "runId": "run-prompt",
                            "messages": [{"role": "user", "content": "write"}],
                            "forwardedProps": {"engine": "claude_code", "workspace": "default"},
                        })

                        async def interrupted():
                            return bool(await store.open_interrupts("thread-recovery"))

                        await wait_until(interrupted)
                    else:
                        await submit(store, env.client, {
                            "threadId": "thread-recovery", "runId": "run-resume",
                            "messages": [], "forwardedProps": {},
                            "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}],
                        })

                        async def succeeded():
                            run = await store.get_run("run-resume")
                            return run is not None and run.status == RunStatus.SUCCEEDED

                        await wait_until(succeeded)
        assert provider.calls == 1
        resumed = await store.get_run("run-resume")
        assert resumed.native_session_ref is not None
    finally:
        await store.close()
```

The `original` Worker exits before the `replacement` Worker starts. Both use the same PostgreSQL store but fresh `RunService`, factory, and empty process-local state. The assertion `provider.calls == 1` proves the tool did not execute twice.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/integration/test_worker_recovery.py::test_resume_succeeds_after_original_worker_is_gone -v`
Expected: FAIL with `EXECUTION_UNKNOWN` from the old process-local lookup.

- [ ] **Step 3: Implement recovery-first Activity flow**

At Activity start, call `read_recovery_boundary` before any orphan classification. Resume an existing active Turn from its persisted checkpoint rather than marking it failed solely for being QUEUED/RUNNING. Build fresh dependencies through the factory for every attempt, commit approval through `request_approval`, and close/revoke on every terminal path. Delete `execution_for`, `execution_origin`, and `drivers` as correctness requirements; any cache left behind must be disposable without changing behavior. After 1000 processed Session events, call Temporal `continue_as_new` with only the stable Session ID, current generation, and pending interrupt IDs; add a Workflow unit test proving that no transcript or credential enters the continuation payload.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/integration/test_worker_recovery.py -q && .venv/bin/python -m pytest tests/integration/test_temporal_prompt_workflow.py tests/integration/test_approvals.py -q && .venv/bin/python -m ruff check src/agui_harness && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/temporal src/agui_harness/core/run_service.py tests/integration/test_worker_recovery.py tests/integration/test_temporal_prompt_workflow.py tests/integration/test_approvals.py
git commit -m "feat: recover approvals on replacement workers"
```

---

### Task 9: Wire replaceable production dependencies and restore Codex API support

**Files:**
- Modify: `src/agui_harness/core/bootstrap.py`
- Modify: `src/agui_harness/api/routes.py`
- Modify: `charts/agui-harness-server/templates/worker.yaml`
- Modify: `charts/agui-harness-server/values.yaml`
- Modify: `src/agui_harness/config.py`
- Test: `tests/unit/test_bootstrap.py`
- Test: `tests/integration/test_api.py`

**Interfaces:**
- Consumes: all earlier ports and factories.
- Produces: production injection for both Harness engines, WorkspaceProvider, SandboxProvider, ToolExecutor, and SessionStore without provider-specific types in routes.

- [ ] **Step 1: Write failing wiring tests**

Assert that `build_services` constructs Claude and Codex factories with the same shared store, that Codex is accepted by `POST /v1/agui/runs`, and that the Chart sets only documented environment variables. Add a regression test that `execution_for` and `drivers` are not consulted for approval resume.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/unit/test_bootstrap.py tests/integration/test_api.py -q`
Expected: FAIL because Codex is still rejected and production wiring is incomplete.

- [ ] **Step 3: Implement production wiring**

Remove the Codex rejection added during the native-only transition. Inject `HarnessFactory`, `SandboxProvider`, `WorkspaceProvider`, `ToolExecutor`, and `CredentialBroker` into Temporal services. Keep LiteLLM and Kubernetes configuration in `Settings` and bootstrap only; routes must not import driver or Kubernetes classes.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/unit/test_bootstrap.py tests/integration/test_api.py tests/integration/test_helm_chart.py -q && helm lint charts/agui-harness-server && .venv/bin/python -m ruff check . && .venv/bin/python -m mypy src`
Expected: all PASS.

Commit:

```bash
git add src/agui_harness/core/bootstrap.py src/agui_harness/api/routes.py src/agui_harness/config.py charts/agui-harness-server tests/unit/test_bootstrap.py tests/integration/test_api.py tests/integration/test_helm_chart.py
git commit -m "feat: wire replaceable harness and sandbox adapters"
```

---

### Task 10: Add crash-window integration and recovery-time verification

**Files:**
- Modify: `tests/integration/test_worker_recovery.py`
- Create: `tests/integration/test_crash_windows.py`
- Modify: `tests/integration/test_native_session_store_postgres.py`

**Interfaces:**
- Consumes: Task 8 recovery path.
- Produces: executable evidence for every spec recovery-matrix row and the 60-second Worker-loss target.

- [ ] **Step 1: Write failing crash-window tests**

Add this executable recovery-boundary matrix using real PostgreSQL:

```python
@pytest.mark.parametrize("point", [
    "before_approval", "after_approval", "before_dispatch", "after_result",
])
@pytest.mark.asyncio
async def test_recovery_boundary_has_expected_owner(store, point):
    run = await store.begin_turn(f"run-{point}", "thread-1", RunKind.PROMPT, f"hash-{point}")
    token = await store.allocate_execution_token(run.id)
    if point != "before_approval":
        await store.request_approval(
            run.id, f"native-{point}", "tool-1", "bash", {"command": "pwd"}, True,
            "i1", token, [],
        )
    if point in {"before_dispatch", "after_result"}:
        call = ToolCall(
            id="tool-1", session_id="thread-1", turn_id=run.id,
            name="bash", input={"command": "pwd"},
            idempotency_key="thread-1:tool-1", mutating=True,
        )
        await store.begin_tool_execution(call, token)
        if point == "after_result":
            await store.commit_tool_result(
                call, ToolResult({"content": [{"type": "text", "text": "ok"}]}), token,
            )
    boundary = await store.read_recovery_boundary("thread-1")
    assert boundary.run_id == run.id
    assert boundary.generation == 1
    assert boundary.execution_token == token
    if point == "after_result":
        result = await store.get_tool_call("thread-1", "tool-1")
        assert result.status == "SUCCEEDED"
```

Then add Worker-loss tests for the same four points by replacing the Worker at each boundary and asserting the next Worker's `provider.calls` count. Use `0` before dispatch, `1` after a committed result, and `1` total after successful recovery.

- [ ] **Step 2: Verify failure**

Run: `.venv/bin/python -m pytest tests/integration/test_crash_windows.py -v`
Expected: FAIL for any unimplemented boundary; do not weaken assertions to make an incomplete path pass.

- [ ] **Step 3: Implement the smallest recovery fixes**

Use the existing transaction and fencing methods; do not add another recovery channel. Where a test exposes a gap, add a focused regression test first, then modify only the responsible store/Activity/executor method. Ensure committed results replay without re-execution and mutating unknown outcomes never replay.

- [ ] **Step 4: Verify and commit**

Run: `.venv/bin/python -m pytest tests/integration/test_crash_windows.py tests/integration/test_worker_recovery.py -q && .venv/bin/python -m ruff check . && .venv/bin/python -m mypy src`
Expected: all PASS and measured Worker recovery <=60 seconds.

Commit:

```bash
git add tests/integration/test_worker_recovery.py tests/integration/test_crash_windows.py tests/integration/test_native_session_store_postgres.py src/agui_harness
git commit -m "test: prove native recovery across crash windows"
```

---

### Task 11: Run dual-engine gVisor E2E and update documentation

**Files:**
- Modify: `tests/e2e/test_cluster_smoke.py`
- Modify: `tests/e2e/conftest.py`
- Modify: `README.md`
- Modify: `README.zh-CN.md`
- Modify: `docs/releases/v0.1.0.md`

**Interfaces:**
- Consumes: all prior tasks.
- Produces: executable dual-engine cluster evidence and accurate documentation.

- [ ] **Step 1: Add failing dual-engine cluster coverage**

Replace the native-only loop with `for engine in ["claude_code", "codex"]`. For both engines, run prompt to approval, stop the Worker before resume, start a replacement, resume while observing the lazy Sandbox, and assert terminal `RUN_FINISHED`. Assert the Sandbox has no model credential or ServiceAccount token and accepts ingress only from the Worker.

- [ ] **Step 2: Verify the new coverage fails on unsupported behavior**

Run: `scripts/helm_e2e.sh`
Expected: FAIL if either engine lacks recovery or credential isolation. Capture logs before cleanup on failure.

- [ ] **Step 3: Implement minimal fixes and update docs**

Fix only defects exposed by the cluster tests using TDD. Update both READMEs and release notes to describe Claude + Codex support, Worker-independent approval recovery, durable SessionStore, and the replaceable gVisor Sandbox port. Do not claim real upstream success without running the corresponding live smoke.

- [ ] **Step 4: Run final verification**

Run:

```bash
.venv/bin/python -m pytest tests/unit tests/contracts tests/integration -q
.venv/bin/python -m ruff check .
.venv/bin/python -m mypy src
helm lint charts/agui-harness-server
helm lint charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml
helm lint charts/agui-harness-server -f charts/agui-harness-server/values-ha.yaml -f charts/agui-harness-server/values-china.yaml
scripts/helm_e2e.sh
```

Expected: all tests PASS, static checks clean, both cluster engines recover after Worker loss, and no credentials appear in Sandbox.

Commit:

```bash
git add tests/e2e README.md README.zh-CN.md docs/releases/v0.1.0.md src/agui_harness charts/agui-harness-server
git commit -m "feat: complete dual-engine worker-independent recovery"
```

---

## Final whole-branch review

After all tasks pass, generate a complete branch diff from the merge base and request a fresh reviewer. Verify specifically:

- No correctness dependency on `execution_for`, `drivers`, SDK Futures, or process-local Sandbox results.
- No missing generation/execution-token check on native writes, public state, ToolCall updates, or Sandbox execution.
- No duplicate prompt or tool execution after Worker loss.
- No transcript content loss across direct/mirror ordering or subagent routing.
- No credential in Temporal, PostgreSQL rows other than provider references, AG-UI events, Sandbox, or logs.
- Both engines pass the same contract and cluster recovery suites.
