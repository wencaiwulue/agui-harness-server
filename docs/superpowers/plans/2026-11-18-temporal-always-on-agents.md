# Temporal Always-On Agents Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add Temporal-driven always-on execution, scheduling, webhooks, durable long-term memory, and multi-replica HA while preserving the existing AG-UI and Claude/Codex behavior.

**Architecture:** PostgreSQL stores business facts and pgvector memory. Long-running Temporal workflows serialize each thread and coordinate approvals, timers, and external events. Existing Session Runner drivers and gVisor execution remain unchanged; API nodes become stateless readers/writers.

**Tech Stack:** Python 3.11, FastAPI, Temporal Python SDK, SQLAlchemy async, PostgreSQL + pgvector, CloudNativePG, kind + gVisor, LiteLLM, pytest.

## Global Constraints

- Preserve all current public AG-UI behavior and the 191-test baseline; new capability defaults to `AH_ALWAYS_ON_ENABLED=false`.
- Support one-time follow-ups, cron schedules, and Bearer-authenticated webhooks with `(source, source_event_id)` deduplication.
- Use PostgreSQL + pgvector, `text-embedding-v4`, and exactly 1024-dimensional embeddings.
- Run daily memory curation at 03:00 UTC, preserving every source record and all versions.
- Temporal frontend, FastAPI, and Session Worker each run at least two replicas with anti-affinity.
- Target RTO ≤ 60 seconds and RPO = 0 for committed facts. Never auto-replay uncertain tool effects; use `EXECUTION_UNKNOWN`.
- Use the execution chain's initial Run ID and original toolCallId for every resume. Do not repeat ToolCallStart/Args/End.
- Raw upstream keys, Virtual Keys, Bearer Tokens, host secret paths, and stack traces must not enter logs, events, memory, or error responses.
- Runner Pods retain gVisor, read-only rootfs, no ServiceAccount token, dropped capabilities, seccomp, resource limits, and default-deny networking.
- Only configured models are allowed. Embedding dimensions other than 1024 are rejected before any write.
- Do not introduce Substrate, SPIFFE, object storage, or a separate memory/vector service.
- Execution decision (confirmed by the user): use raw `user_id:thread_id` Workflow IDs; both parts must be non-empty and contain no colon.
- Execution decision (confirmed by the user): AgentThreadWorkflow is persistent across Runs, consumes a FIFO of submitted events serially, and exposes `last_status` and `processed_event_count` queries. Task 5/6 examples that await `handle.result()` or return after a normal status are superseded by this constraint.

---

### Task 1: Add Temporal and PostgreSQL configuration

**Files:**
- Modify: `pyproject.toml`
- Modify: `src/agui_harness/config.py`
- Modify: `deploy/constraints.txt`
- Modify: `scripts/prepare-build-assets.py`
- Test: `tests/unit/test_always_on_config.py`

**Interfaces:**
- Produces: `Settings.always_on_enabled`, `temporal_host`, `temporal_namespace`, `temporal_task_queue`, `memory_model`, `embedding_dimensions`, and `embedding_model`.

- [ ] **Step 1: Write the failing test**

```python
from agui_harness.config import Settings


def test_always_on_defaults_are_safe():
    settings = Settings(always_on_enabled=False)
    assert settings.always_on_enabled is False
    assert settings.temporal_host == "localhost:7233"
    assert settings.temporal_namespace == "default"
    assert settings.temporal_task_queue == "agui-harness"
    assert settings.memory_model == "claude-default"
    assert settings.embedding_model == "text-embedding-v4"
    assert settings.embedding_dimensions == 1024
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/unit/test_always_on_config.py -v`
Expected: FAIL with `AttributeError: 'Settings' object has no attribute 'always_on_enabled'`.

- [ ] **Step 3: Add dependencies and settings**

Add to `pyproject.toml` dependencies:

```toml
"temporalio>=1.20,<2",
"psycopg[async]>=3.2,<4",
"pgvector>=0.3,<1",
"croniter>=2,<7",
```

Pin the same versions in `deploy/constraints.txt` and add their Linux ARM64 wheels to `scripts/prepare-build-assets.py` so the existing offline Docker builds continue to work.

Append to `Settings`:

```python
    always_on_enabled: bool = False
    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "agui-harness"
    memory_model: str = "claude-default"
    embedding_model: str = "text-embedding-v4"
    embedding_dimensions: int = 1024
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest tests/unit/test_always_on_config.py -v`
Expected: `1 passed`.

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml src/agui_harness/config.py deploy/constraints.txt scripts/prepare-build-assets.py tests/unit/test_always_on_config.py
git commit -m "feat: add always-on configuration"
```

---

### Task 2: Generalize state storage for PostgreSQL and pgvector

**Files:**
- Create: `src/agui_harness/store/postgres.py`
- Create: `src/agui_harness/store/inbox_models.py`
- Modify: `src/agui_harness/core/bootstrap.py`
- Test: `tests/contracts/test_postgres_store.py`

**Interfaces:**
- Consumes: existing `SQLiteStore` and its StateStore implementation.
- Produces: `PostgresStore` with the same methods and `migrate()` creating the vector extension.

- [ ] **Step 1: Write the failing contract test**

```python
import os
import pytest
from agui_harness.domain import Engine
from agui_harness.store.postgres import PostgresStore


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
@pytest.mark.asyncio
async def test_postgres_store_supports_existing_contract():
    store = PostgresStore(os.environ["AH_TEST_POSTGRES_URL"])
    await store.migrate()
    thread = await store.create_thread("pg-thread", "alice", "default", Engine.CLAUDE_CODE, None)
    assert thread.id == "pg-thread"
    assert (await store.get_thread(thread.id)).user_id == "alice"
    await store.close()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `AH_TEST_POSTGRES_URL=postgresql+psycopg://postgres:postgres@localhost:5432/agui_test .venv/bin/python -m pytest tests/contracts/test_postgres_store.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.store.postgres`.

- [ ] **Step 3: Implement the PostgreSQL adapter**

Create `src/agui_harness/store/postgres.py`:

```python
from sqlalchemy import text
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.store.models import Base
from agui_harness.store.inbox_models import InboxEventRow


class PostgresStore(SQLiteStore):
    async def migrate(self) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)
```

Also create `store/inbox_models.py` with `InboxEventRow` using the existing `Base` and fields `event_id`, `event_type`, `user_id`, `thread_id`, `run_id`, `source`, `source_event_id`, `request_hash`, `payload_json`, `status`, `available_at`, `created_at`, `started_at`, `finished_at`, and `error_code`. Add a unique constraint on `(source, source_event_id)` so webhook deduplication is enforced by PostgreSQL rather than only in memory.

In `build_services`, choose the adapter without changing other construction:

```python
    if settings.database_url.startswith("postgresql"):
        from agui_harness.store.postgres import PostgresStore
        store = PostgresStore(settings.database_url)
    else:
        store = SQLiteStore(settings.database_url)
```

- [ ] **Step 4: Run tests to verify the adapter and existing SQLite behavior**

Run: `.venv/bin/python -m pytest tests/contracts/test_postgres_store.py tests/unit/test_sqlite_store.py -q`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/store/postgres.py src/agui_harness/core/bootstrap.py tests/contracts/test_postgres_store.py
git commit -m "feat: add PostgreSQL state adapter"
```

---

### Task 3: Add one-shot SQLite to PostgreSQL migration

**Files:**
- Create: `scripts/migrate_sqlite_to_postgres.py`
- Test: `tests/integration/test_sqlite_postgres_migration.py`

**Interfaces:**
- Consumes: the six existing SQLite tables.
- Produces: idempotent migration with row counts and max event sequence validation.

- [ ] **Step 1: Write the failing migration test**

```python
import os
import sqlite3
import pytest
from scripts.migrate_sqlite_to_postgres import migrate


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_preserves_rows_and_event_sequence(tmp_path):
    source = tmp_path / "source.db"
    db = sqlite3.connect(source)
    from sqlalchemy import create_engine
    from agui_harness.store.models import Base
    Base.metadata.create_all(create_engine(f"sqlite:///{source}"))
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'claude_code', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 7, 'r1', 'RUN_STARTED', '{}', '2026-01-01')")
    db.commit()
    result = migrate(str(source), os.environ["AH_TEST_POSTGRES_URL"].replace("+psycopg", ""))
    assert result["threads"] == 1
    assert result["events"] == 1
    assert result["max_event_seq"] == 7
```

- [ ] **Step 2: Run test to verify it fails**

Run: `AH_TEST_POSTGRES_URL=postgresql+psycopg://postgres:postgres@localhost:5432/agui_test .venv/bin/python -m pytest tests/integration/test_sqlite_postgres_migration.py -v`
Expected: FAIL with `ModuleNotFoundError: scripts.migrate_sqlite_to_postgres`.

- [ ] **Step 3: Implement migration with validation**

Create `scripts/migrate_sqlite_to_postgres.py`:

```python
import json
import sqlite3
import psycopg


TABLES = {
    "threads": ["id", "user_id", "workspace_id", "engine", "model", "created_at"],
    "runs": ["id", "thread_id", "kind", "status", "request_hash", "error_code", "created_at", "started_at", "updated_at"],
    "events": ["thread_id", "seq", "run_id", "type", "payload_json", "created_at"],
    "interrupts": ["id", "thread_id", "origin_run_id", "tool_call_id", "engine_ref", "request_json", "response_json", "status", "resolution_run_id", "expires_at", "created_at"],
    "execution_sessions": ["id", "backend_ref", "native_session_ref", "runner_url", "thread_id", "user_id", "engine", "workspace_path", "home_path", "pvc_name", "model", "status", "cleaned_up", "created_at"],
    "credential_leases": ["id", "provider_ref", "endpoint", "expires_at", "revoked", "thread_id", "created_at"],
}


def migrate(source_path: str, postgres_url: str) -> dict[str, int]:
    source = sqlite3.connect(source_path)
    source.row_factory = sqlite3.Row
    counts = {}
    with psycopg.connect(postgres_url) as target:
        with target.transaction():
            for table, columns in TABLES.items():
                rows = source.execute(f"SELECT {','.join(columns)} FROM {table}").fetchall()
                counts[table] = len(rows)
                for row in rows:
                    values = [json.dumps(value) if key in {"payload_json", "request_json", "response_json"} else row[key] for key, value in zip(columns, row)]
                    placeholders = ",".join(["%s"] * len(columns))
                    target.execute(
                        f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders}) ON CONFLICT DO NOTHING",
                        values,
                    )
            max_seq = target.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
            source_max = source.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
            if max_seq != source_max:
                raise RuntimeError("event sequence validation failed")
            counts["max_event_seq"] = max_seq
    source.close()
    return counts


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("source")
    parser.add_argument("postgres_url")
    args = parser.parse_args()
    print(migrate(args.source, args.postgres_url))
```

- [ ] **Step 4: Run migration test to verify it passes**

Run: `AH_TEST_POSTGRES_URL=postgresql+psycopg://postgres:postgres@localhost:5432/agui_test .venv/bin/python -m pytest tests/integration/test_sqlite_postgres_migration.py -v`
Expected: `1 passed`.

- [ ] **Step 5: Commit**

```bash
git add scripts/migrate_sqlite_to_postgres.py tests/integration/test_sqlite_postgres_migration.py
git commit -m "feat: add one-shot SQLite PostgreSQL migration"
```

---

### Task 4: Add Temporal client and execution-chain identity

**Files:**
- Create: `src/agui_harness/temporal/__init__.py`
- Create: `src/agui_harness/temporal/client.py`
- Test: `tests/unit/test_temporal_client.py`

**Interfaces:**
- Produces: `thread_workflow_id(user_id, thread_id)` and `start_or_signal(client, workflow_type, event, task_queue)`.

- [ ] **Step 1: Write the failing identity test**

```python
import pytest
from agui_harness.temporal.client import start_or_signal, thread_workflow_id


@pytest.mark.asyncio
async def test_start_or_signal_is_idempotent_by_workflow_id():
    class FakeClient:
        def __init__(self):
            self.started = []
            self.signaled = []

        async def start_workflow(self, run, event, *, id, task_queue):
            if self.started:
                from temporalio.exceptions import WorkflowAlreadyStartedError
                raise WorkflowAlreadyStartedError(id)
            self.started.append((id, event))

        def get_workflow_handle(self, workflow_id):
            async def signal(event):
                self.signaled.append((workflow_id, event))
            return type("Handle", (), {"signal": staticmethod(signal)})()

    client = FakeClient()
    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt"}
    workflow_type = type("FakeWorkflow", (), {"run": lambda event: event})
    await start_or_signal(client, workflow_type, event, "agui-harness")
    await start_or_signal(client, workflow_type, event, "agui-harness")
    assert client.started == [("alice:t1", event)]
    assert client.signaled == [("alice:t1", event)]
    assert thread_workflow_id("alice", "t1") == "alice:t1"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/unit/test_temporal_client.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.temporal`.

- [ ] **Step 3: Implement client identity and start-or-signal**

Create `src/agui_harness/temporal/client.py`:

```python
from temporalio.exceptions import WorkflowAlreadyStartedError


def thread_workflow_id(user_id: str, thread_id: str) -> str:
    if not user_id or not thread_id or ":" in user_id or ":" in thread_id:
        raise ValueError("user_id and thread_id must be non-empty and cannot contain ':'")
    return f"{user_id}:{thread_id}"


async def start_or_signal(client, workflow_type, event: dict, task_queue: str) -> None:
    workflow_id = thread_workflow_id(event["user_id"], event["thread_id"])
    try:
        await client.start_workflow(
            workflow_type.run,
            event,
            id=workflow_id,
            task_queue=task_queue,
        )
    except WorkflowAlreadyStartedError:
        handle = client.get_workflow_handle(workflow_id)
        await handle.signal("submit", event)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest tests/unit/test_temporal_client.py -v`
Expected: `1 passed`.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/temporal/__init__.py src/agui_harness/temporal/client.py tests/unit/test_temporal_client.py
git commit -m "feat: add Temporal workflow identity"
```

---

### Task 5: Implement AgentThreadWorkflow prompt execution

**Files:**
- Create: `src/agui_harness/temporal/workflows.py`
- Create: `src/agui_harness/temporal/activities.py`
- Create: `src/agui_harness/temporal/services.py`
- Test: `tests/integration/test_temporal_prompt_workflow.py`

**Interfaces:**
- Consumes: existing `RunService.start_prompt` and `start_or_signal`.
- Produces: `AgentThreadWorkflow` and `execute_turn(event)` activity.

- [ ] **Step 1: Write the failing workflow test**

```python
import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.activities import execute_turn
from agui_harness.domain import RunStatus


@pytest.mark.asyncio
async def test_prompt_workflow_executes_activity():
    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt", "payload": {"request": "hello", "request_hash": "h1"}
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services
    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            return SimpleNamespace(status=RunStatus.SUCCEEDED)
    configure_services(FakeRunService(), SimpleNamespace())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, event, id="alice:t1", task_queue="agui-test")
            result = await handle.result()
            assert result == RunStatus.SUCCEEDED.value
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/integration/test_temporal_prompt_workflow.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.temporal.workflows`.

- [ ] **Step 3: Implement activity and serial workflow**

Create `src/agui_harness/temporal/services.py`:

```python
from dataclasses import dataclass


@dataclass
class TurnServices:
    runs: object
    approvals: object


_services: TurnServices | None = None


def configure_services(runs, approvals) -> None:
    global _services
    _services = TurnServices(runs, approvals)


def get_services() -> TurnServices:
    if _services is None:
        raise RuntimeError("Temporal services are not configured")
    return _services
```

Create `src/agui_harness/temporal/activities.py`:

```python
from temporalio import activity
from agui_harness.temporal.services import get_services


@activity.defn
async def execute_turn(event: dict) -> str:
    services = get_services()
    if event["event_type"] in {"prompt", "followup", "cron", "webhook"}:
        run = await services.runs.start_prompt(event["user_id"], event["payload"]["request"], event["payload"]["request_hash"])
    elif event["event_type"] == "resume":
        run = await services.approvals.start_resume(event["user_id"], event["payload"]["request"], event["payload"]["request_hash"])
    else:
        raise ValueError(f"unsupported event type: {event['event_type']}")
    return run.status.value
```

Create `src/agui_harness/temporal/workflows.py`:

```python
from datetime import timedelta
from temporalio import workflow
from agui_harness.temporal.activities import execute_turn


@workflow.defn
class AgentThreadWorkflow:
    @workflow.run
    async def run(self, event: dict) -> str:
        return await workflow.execute_activity(
            execute_turn,
            event,
            start_to_close_timeout=timedelta(hours=1),
        )
```

Use a fake service in the test to return `RunStatus.SUCCEEDED`; the production worker will inject the real service.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest tests/integration/test_temporal_prompt_workflow.py -v`
Expected: `1 passed`.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/temporal/workflows.py src/agui_harness/temporal/activities.py tests/integration/test_temporal_prompt_workflow.py
git commit -m "feat: execute prompts in Temporal workflows"
```

---

### Task 6: Preserve approval state and repeated resume semantics

**Files:**
- Modify: `src/agui_harness/temporal/workflows.py`
- Modify: `src/agui_harness/temporal/activities.py`
- Test: `tests/integration/test_temporal_approval_workflow.py`

**Interfaces:**
- Consumes: existing ApprovalService and execution_origin behavior.
- Produces: long-running workflow that waits for resume signals and supports repeated interrupts.

- [ ] **Step 1: Write the failing repeated-approval test**

```python
import pytest
from agui_harness.domain import RunStatus
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.activities import execute_turn
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker


@pytest.mark.asyncio
async def test_workflow_waits_for_resume_and_repeated_interrupts():
    first = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt", "payload": {"request": "hello", "request_hash": "h1"}
    resume = {"event_id": "e2", "user_id": "alice", "thread_id": "t1", "run_id": "r2", "event_type": "resume", "payload": {"request": "allow", "request_hash": "h2"}
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services
    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            return SimpleNamespace(status=RunStatus.INTERRUPTED)
    class FakeApprovals:
        def __init__(self):
            self.calls = 0
        async def start_resume(self, user_id, request, request_hash):
            self.calls += 1
            status = RunStatus.INTERRUPTED if self.calls == 1 else RunStatus.SUCCEEDED
            return SimpleNamespace(status=status)
    configure_services(FakeRunService(), FakeApprovals())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, first, id="alice:t1", task_queue="agui-test")
            await handle.signal("submit", resume)
            result = await handle.result()
            assert result == RunStatus.SUCCEEDED.value
```

The fake activity returns `INTERRUPTED` for the prompt, `INTERRUPTED` for the first resume, and `SUCCEEDED` for the second resume.

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/integration/test_temporal_approval_workflow.py -v`
Expected: FAIL because the current workflow executes only one activity and cannot wait for resume.

- [ ] **Step 3: Implement signal-driven long-running workflow**

Replace `AgentThreadWorkflow` with:

```python
from datetime import timedelta
from temporalio import workflow
from agui_harness.domain import RunStatus
from agui_harness.temporal.activities import execute_turn


@workflow.defn
class AgentThreadWorkflow:
    @workflow.run
    async def run(self, first_event: dict) -> str:
        event = first_event
        while True:
            status = await workflow.execute_activity(
                execute_turn,
                event,
                start_to_close_timeout=timedelta(hours=1),
            )
            if status != RunStatus.INTERRUPTED.value:
                return status
            event = await workflow.wait_condition(
                lambda: self._resume_event is not None
            ) or self._resume_event
            self._resume_event = None

    @workflow.signal
    def submit(self, event: dict) -> None:
        self._resume_event = event

    @workflow.init
    def __init__(self) -> None:
        self._resume_event = None
```

Ensure the resume activity still calls `ApprovalService.start_resume`, so execution_origin and original toolCallId are preserved.

- [ ] **Step 4: Run approval and existing prompt tests**

Run: `.venv/bin/python -m pytest tests/integration/test_temporal_approval_workflow.py tests/integration/test_temporal_prompt_workflow.py -q`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/temporal/workflows.py src/agui_harness/temporal/activities.py tests/integration/test_temporal_approval_workflow.py
git commit -m "feat: preserve approval state in Temporal"
```

---

### Task 7: Add one-time follow-up timers

**Files:**
- Modify: `src/agui_harness/temporal/workflows.py`
- Create: `src/agui_harness/api/followups.py`
- Test: `tests/integration/test_followup_timer.py`

**Interfaces:**
- Produces: `schedule_followup(event)` workflow helper and `POST /v1/threads/{thread_id}/followups`.

- [ ] **Step 1: Write the failing timer test**

```python
import pytest
from agui_harness.temporal.workflows import next_followup_time
from datetime import datetime, timezone


def test_followup_must_be_utc_and_future():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert next_followup_time("2026-01-01T01:00:00Z", now).isoformat() == "2026-01-01T01:00:00+00:00"
    with pytest.raises(ValueError, match="must be in the future"):
        next_followup_time("2025-01-01T00:00:00Z", now)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/integration/test_followup_timer.py -v`
Expected: FAIL with `ImportError: cannot import name 'next_followup_time'`.

- [ ] **Step 3: Implement timer validation and workflow scheduling**

Add to `workflows.py`:

```python
from datetime import datetime, timezone


def next_followup_time(run_at: str, now: datetime) -> datetime:
    if now.tzinfo is None:
        raise ValueError("now must include timezone")
    target = datetime.fromisoformat(run_at.replace("Z", "+00:00"))
    if target.tzinfo is None:
        raise ValueError("run_at must include timezone")
    if target <= now:
        raise ValueError("run_at must be in the future")
    return target
```

Add to `workflows.py`:

```python
async def schedule_followup(event: dict) -> str:
    target = next_followup_time(event["run_at"], workflow.now())
    await workflow.sleep(max(0, (target - workflow.now()).total_seconds()))
    event = {**event, "source": "followup"}
    return await workflow.execute_activity(
        execute_turn,
        event,
        start_to_close_timeout=timedelta(hours=1),
    )
```

Call `schedule_followup` from AgentThreadWorkflow for `event_type == "followup"`, and create `api/followups.py` with this handler:

```python
import hashlib
import uuid
from datetime import datetime, timezone
from fastapi import APIRouter, Request
from agui_harness.api.auth import current_user
from agui_harness.temporal.client import start_or_signal
from agui_harness.temporal.workflows import AgentThreadWorkflow, next_followup_time

router = APIRouter()


@router.post("/v1/threads/{thread_id}/followups", status_code=202)
async def create_followup(thread_id: str, body: dict, request: Request):
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None or thread.user_id != user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    next_followup_time(body["run_at"], datetime.now(timezone.utc))
    event = {
        "event_id": uuid.uuid4().hex,
        "event_type": "followup",
        "user_id": user_id,
        "thread_id": thread_id,
        "run_id": uuid.uuid4().hex,
        "run_at": body["run_at"],
        "payload": {
            "request": body["prompt"],
            "request_hash": hashlib.sha256(body["prompt"].encode()).hexdigest(),
        },
    }
    await start_or_signal(request.app.state.temporal_client, AgentThreadWorkflow, event, request.app.state.settings.temporal_task_queue)
    return {"accepted": True, "event_id": event["event_id"]}
```

Include the missing `HarnessError` import and return HTTP 202.

Create `api/followups.py` with a handler that validates the current user's thread, calls `next_followup_time`, inserts the event, and returns `202` with the `event_id`.

- [ ] **Step 4: Run the timer test**

Run: `.venv/bin/python -m pytest tests/integration/test_followup_timer.py -v`
Expected: `1 passed`.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/temporal/workflows.py src/agui_harness/api/followups.py tests/integration/test_followup_timer.py
git commit -m "feat: add one-time follow-up timers"
```

---

### Task 8: Add cron schedule workflows

**Files:**
- Create: `src/agui_harness/temporal/cron.py`
- Create: `src/agui_harness/api/schedules.py`
- Test: `tests/unit/test_cron_schedule.py`

**Interfaces:**
- Consumes: `execute_turn` and the same event schema.
- Produces: `next_cron_time(expression, now)` and `CronWorkflow`.

- [ ] **Step 1: Write the failing cron test**

```python
from datetime import datetime, timezone
import pytest
from agui_harness.temporal.cron import next_cron_time


def test_cron_uses_utc_and_deterministic_event_id():
    now = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    next_time, event_id = next_cron_time("0 3 * * *", now, "alice", "t1")
    assert next_time.isoformat() == "2026-01-02T03:00:00+00:00"
    assert event_id == "cron:alice:t1:2026-01-02T03:00:00Z"
    with pytest.raises(ValueError):
        next_cron_time("not-a-cron", now, "alice", "t1")
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/unit/test_cron_schedule.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.temporal.cron`.

- [ ] **Step 3: Implement cron calculation and workflow**

Create `temporal/cron.py`:

```python
from datetime import datetime, timedelta, timezone
from croniter import croniter
from temporalio import workflow
from agui_harness.temporal.activities import execute_turn


def next_cron_time(expression: str, now: datetime, user_id: str, thread_id: str) -> tuple[datetime, str]:
    if not croniter.is_valid(expression):
        raise ValueError("invalid cron expression")
    next_time = croniter(expression, now).get_next(datetime)
    if next_time.tzinfo is None:
        next_time = next_time.replace(tzinfo=timezone.utc)
    event_id = f"cron:{user_id}:{thread_id}:{next_time.isoformat().replace('+00:00', 'Z')}"
    return next_time, event_id


@workflow.defn
class CronWorkflow:
    @workflow.run
    async def run(self, event: dict) -> str:
        while True:
            next_time, event_id = next_cron_time(event["cron"], workflow.now(), event["user_id"], event["thread_id"])
            event["event_id"] = event_id
            event["payload"]["request_hash"] = event_id
            await workflow.sleep(max(0, (next_time - workflow.now()).total_seconds()))
            await workflow.execute_activity(execute_turn, event, start_to_close_timeout=timedelta(hours=1))
```

Create `api/schedules.py` with create/delete handlers:

```python
import uuid
from fastapi import APIRouter, Request
from agui_harness.api.auth import current_user
from agui_harness.errors import HarnessError
from agui_harness.temporal.cron import CronWorkflow

router = APIRouter()


@router.post("/v1/schedules", status_code=202)
async def create_schedule(body: dict, request: Request):
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(body["thread_id"])
    if thread is None or thread.user_id != user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    schedule_id = f"cron:{user_id}:{thread.id}:{uuid.uuid4().hex}"
    event = {**body, "event_id": schedule_id, "event_type": "cron", "user_id": user_id, "source": "cron"}
    event["payload"] = {"request": body["prompt"], "request_hash": schedule_id}
    await request.app.state.temporal_client.start_workflow(
        CronWorkflow.run,
        event,
        id=schedule_id,
        task_queue=request.app.state.settings.temporal_task_queue,
    )
    return {"schedule_id": schedule_id}


@router.delete("/v1/schedules/{schedule_id}")
async def delete_schedule(schedule_id: str, request: Request):
    user_id = current_user(request)
    if not schedule_id.startswith(f"cron:{user_id}:"):
        raise HarnessError("FORBIDDEN", "not your schedule", 403)
    handle = request.app.state.temporal_client.get_workflow_handle(schedule_id)
    await handle.cancel()
    return {"cancelled": True}
```

- [ ] **Step 4: Run cron tests**

Run: `.venv/bin/python -m pytest tests/unit/test_cron_schedule.py -v`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/temporal/cron.py src/agui_harness/api/schedules.py tests/unit/test_cron_schedule.py
git commit -m "feat: add cron-driven always-on workflows"
```

---

### Task 9: Add authenticated and deduplicated webhooks

**Files:**
- Create: `src/agui_harness/api/webhooks.py`
- Create: `src/agui_harness/store/webhook_sources.py`
- Test: `tests/integration/test_webhook_ingest.py`

**Interfaces:**
- Produces: source configuration with token hash, and `POST /v1/webhooks/{source}` returning 202 exactly once per `(source, source_event_id)`.

- [ ] **Step 1: Write the failing webhook test**

```python
from fastapi.testclient import TestClient


def test_webhook_accepts_once_and_rejects_duplicates(client, inbox_store):
    body = {"source_event_id": "github-1", "thread_id": "t1", "request_hash": "h1", "prompt": "review the change"}
    headers = {"Authorization": "Bearer test-token"}
    first = client.post("/v1/webhooks/github", json=body, headers=headers)
    second = client.post("/v1/webhooks/github", json=body, headers=headers)
    assert first.status_code == 202
    assert second.status_code == 202
    assert second.json()["duplicate"] is True
    assert len(inbox_store.events) == 1
    bad = client.post("/v1/webhooks/github", json=body, headers={"Authorization": "Bearer wrong"})
    assert bad.status_code == 401
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/integration/test_webhook_ingest.py -v`
Expected: 404 for the new route.

- [ ] **Step 3: Implement token hashing and idempotent ingestion**

Create `store/webhook_sources.py`:

```python
import hashlib
import hmac


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def token_matches(token: str, expected_hash: str) -> bool:
    return hmac.compare_digest(token_hash(token), expected_hash)
```

Create `store/inbox.py`:

```python
import uuid
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from agui_harness.store.inbox_models import InboxEventRow


class InboxStore:
    def __init__(self, store):
        self.store = store

    async def create_webhook_event(self, source, user_id, body):
        event = {
            "event_id": uuid.uuid4().hex,
            "event_type": "webhook",
            "user_id": user_id,
            "thread_id": body["thread_id"],
            "run_id": body.get("run_id", uuid.uuid4().hex),
            "source": source,
            "source_event_id": body["source_event_id"],
            "request_hash": body["request_hash"],
            "payload_json": {"prompt": body["prompt"]},
            "status": "pending",
        }
        row = InboxEventRow(**event)
        async with AsyncSession(self.store.engine) as session:
            try:
                async with session.begin():
                    session.add(row)
                return event, False
            except IntegrityError:
                existing = await session.scalar(
                    select(InboxEventRow).where(
                        InboxEventRow.source == source,
                        InboxEventRow.source_event_id == body["source_event_id"],
                    )
                )
                return existing, True
```

Create `api/webhooks.py` with `POST /v1/webhooks/{source}`:

```python
from fastapi import APIRouter, Request
from agui_harness.errors import HarnessError
from agui_harness.store.webhook_sources import token_matches
from agui_harness.temporal.client import start_or_signal
from agui_harness.temporal.workflows import AgentThreadWorkflow
from dataclasses import dataclass


@dataclass(frozen=True)
class WebhookSource:
    token_hash: str
    user_id: str
    thread_id: str


router = APIRouter()


@router.post("/v1/webhooks/{source}")
async def ingest(source: str, body: dict, request: Request):
    config = request.app.state.webhook_sources.get(source)
    if config is None:
        raise HarnessError("NOT_FOUND", "webhook source not found", 404)
    authorization = request.headers.get("Authorization", "")
    if not authorization.startswith("Bearer ") or not token_matches(authorization[7:], config.token_hash):
        raise HarnessError("UNAUTHORIZED", "invalid webhook token", 401)
    if not body.get("source_event_id") or not body.get("prompt") or not body.get("thread_id") or not body.get("request_hash"):
        raise HarnessError("INVALID_EVENT", "source_event_id, prompt, thread_id, and request_hash are required", 400)
    event, duplicate = await request.app.state.inbox.create_webhook_event(source, config.user_id, body)
    if not duplicate:
        event["payload"] = {"request": body["prompt"], "request_hash": body["request_hash"]}
        await start_or_signal(
            request.app.state.temporal_client,
            AgentThreadWorkflow,
            event,
            request.app.state.settings.temporal_task_queue,
        )
    return {"accepted": True, "duplicate": duplicate, "event_id": event["event_id"]}
```

- [ ] **Step 4: Run webhook tests**

Run: `.venv/bin/python -m pytest tests/integration/test_webhook_ingest.py -v`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/api/webhooks.py src/agui_harness/store/webhook_sources.py tests/integration/test_webhook_ingest.py
git commit -m "feat: add authenticated deduplicated webhooks"
```

---

### Task 10: Add durable memory and pgvector retrieval

**Files:**
- Create: `src/agui_harness/store/memory_models.py`
- Create: `src/agui_harness/memory/service.py`
- Create: `src/agui_harness/memory/__init__.py`
- Test: `tests/contracts/test_memory_service.py`

**Interfaces:**
- Produces: `write_memory`, `search_memories`, and `update_progress`, scoped to user/thread and active records.

- [ ] **Step 1: Write the failing memory test**

```python
import os
import pytest
from agui_harness.memory.service import MemoryService


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
@pytest.mark.asyncio
async def test_memory_search_is_scoped_to_user_and_active_version():
    service = MemoryService(os.environ["AH_TEST_POSTGRES_URL"], embedding_model="text-embedding-v4", dimensions=1024)
    await service.migrate()
    await service.write_memory("alice", "t1", "instruction", "use pytest", [0.0] * 1024)
    await service.write_memory("bob", "t1", "instruction", "do not share", [0.0] * 1024)
    results = await service.search_memories("alice", "t1", [0.0] * 1024, limit=6)
    assert len(results) == 1
    assert results[0].content == "use pytest"
    with pytest.raises(ValueError, match="1024"):
        await service.search_memories("alice", "t1", [0.0] * 3, limit=6)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `AH_TEST_POSTGRES_URL=postgresql+psycopg://postgres:postgres@localhost:5432/agui_test .venv/bin/python -m pytest tests/contracts/test_memory_service.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.memory`.

- [ ] **Step 3: Implement memory models and scoped retrieval**

Create `store/memory_models.py` with `MemoryDocumentRow` and `MemoryEmbeddingRow`, using `pgvector.sqlalchemy.Vector`:

```python
from sqlalchemy import Column, DateTime, ForeignKey, Integer, String, Text, func
from sqlalchemy.orm import declarative_base
from pgvector.sqlalchemy import Vector

Base = declarative_base()


class MemoryDocumentRow(Base):
    __tablename__ = "memory_documents"
    id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False, index=True)
    thread_id = Column(String, nullable=True, index=True)
    kind = Column(String, nullable=False)
    title = Column(String, nullable=True)
    content = Column(Text, nullable=False)
    source_ref = Column(String, nullable=True)
    version = Column(Integer, nullable=False, default=1)
    status = Column(String, nullable=False, default="active")
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())


class MemoryEmbeddingRow(Base):
    __tablename__ = "memory_embeddings"
    document_id = Column(ForeignKey("memory_documents.id"), primary_key=True)
    version = Column(Integer, primary_key=True)
    embedding_model = Column(String, nullable=False)
    embedding = Column(Vector(1024), nullable=False)
    content_hash = Column(String, nullable=False)
```

Implement `MemoryService` with these complete methods:

```python
import hashlib
import uuid
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from agui_harness.store.memory_models import Base, MemoryDocumentRow, MemoryEmbeddingRow


class MemoryService:
    def __init__(self, url, embedding_model, dimensions):
        self.engine = __import__("sqlalchemy.ext.asyncio", fromlist=["create_async_engine"]).create_async_engine(url)
        self.embedding_model = embedding_model
        self.dimensions = dimensions

    async def migrate(self):
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def write_memory(self, user_id, thread_id, kind, content, embedding):
        if len(embedding) != self.dimensions:
            raise ValueError(f"embedding must have {self.dimensions} dimensions")
        document = MemoryDocumentRow(
            id=uuid.uuid4().hex,
            user_id=user_id,
            thread_id=thread_id,
            kind=kind,
            content=content,
        )
        async with AsyncSession(self.engine) as session:
            async with session.begin():
                session.add(document)
                session.add(MemoryEmbeddingRow(
                    document_id=document.id,
                    version=document.version,
                    embedding_model=self.embedding_model,
                    embedding=embedding,
                    content_hash=hashlib.sha256(content.encode()).hexdigest(),
                ))
        return document

    async def search_memories(self, user_id, thread_id, query_embedding, limit=6):
        if len(query_embedding) != self.dimensions:
            raise ValueError(f"embedding must have {self.dimensions} dimensions")
        query = (
            select(MemoryDocumentRow)
            .join(MemoryEmbeddingRow, MemoryEmbeddingRow.document_id == MemoryDocumentRow.id)
            .where(
                MemoryDocumentRow.user_id == user_id,
                MemoryDocumentRow.thread_id == thread_id,
                MemoryDocumentRow.status == "active",
                MemoryEmbeddingRow.version == MemoryDocumentRow.version,
            )
            .order_by(MemoryEmbeddingRow.embedding.cosine_distance(query_embedding))
            .limit(limit)
        )
        async with AsyncSession(self.engine) as session:
            return list((await session.scalars(query)).all())

    async def update_progress(self, user_id, thread_id, content, embedding):
        return await self.write_memory(user_id, thread_id, "progress", content, embedding)

    async def get_document(self, document_id):
        async with AsyncSession(self.engine) as session:
            return await session.get(MemoryDocumentRow, document_id)
```

- [ ] **Step 4: Run memory tests**

Run: `AH_TEST_POSTGRES_URL=postgresql+psycopg://postgres:postgres@localhost:5432/agui_test .venv/bin/python -m pytest tests/contracts/test_memory_service.py -v`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/store/memory_models.py src/agui_harness/memory/__init__.py src/agui_harness/memory/service.py tests/contracts/test_memory_service.py
git commit -m "feat: add durable pgvector memory retrieval"
```

---

### Task 11: Add daily memory curation with version history

**Files:**
- Create: `src/agui_harness/memory/curation.py`
- Create: `src/agui_harness/temporal/curation_workflow.py`
- Test: `tests/integration/test_memory_curation.py`

**Interfaces:**
- Consumes: `MemoryService` and `memory_model` from Settings.
- Produces: `curate_user_memory(user_id)` and `MemoryCurationWorkflow` scheduled at 03:00 UTC.

- [ ] **Step 1: Write the failing curation test**

```python
import pytest
from agui_harness.memory.curation import next_curation_time, curate_user_memory
from datetime import datetime, timezone


def test_next_curation_is_0300_utc():
    now = datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)
    assert next_curation_time(now).isoformat() == "2026-01-01T03:00:00+00:00"
    now = datetime(2026, 1, 1, 4, 0, tzinfo=timezone.utc)
    assert next_curation_time(now).isoformat() == "2026-01-02T03:00:00+00:00"


@pytest.mark.asyncio
async def test_curation_preserves_source_and_supersedes_only_curated_note(memory_service):
    await memory_service.write_memory("alice", "t1", "note", "old fact", [0.0] * 1024)
    result = await curate_user_memory(memory_service, "alice")
    assert result.status == "done"
    source = await memory_service.get_document(result.source_document_ids[0])
    assert source.content == "old fact"
    assert result.curated_version == 1
    second = await curate_user_memory(memory_service, "alice")
    assert second.curated_version == 2
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest tests/integration/test_memory_curation.py -v`
Expected: FAIL with `ModuleNotFoundError: agui_harness.memory.curation`.

- [ ] **Step 3: Implement daily curation and versioned commit**

Create `memory/curation.py`:

```python
from datetime import datetime, timedelta, timezone
from temporalio import activity


def next_curation_time(now: datetime) -> datetime:
    candidate = now.replace(hour=3, minute=0, second=0, microsecond=0)
    if now >= candidate:
        candidate += timedelta(days=1)
    return candidate


@activity.defn
async def curate_user_memory(service, user_id: str) -> object:
    return await service.curate(user_id)
```

Create `temporal/curation_workflow.py`:

```python
from temporalio import workflow
from agui_harness.memory.curation import next_curation_time, curate_user_memory


@workflow.defn
class MemoryCurationWorkflow:
    @workflow.run
    async def run(self, user_id: str) -> str:
        while True:
            target = next_curation_time(workflow.now())
            await workflow.sleep(max(0, (target - workflow.now()).total_seconds()))
            result = await workflow.execute_activity(curate_user_memory, user_id, start_to_close_timeout=1800)
            if result.status == "done":
                return "done"
```

Implement `MemoryService.curate` with this complete behavior:

```python
from dataclasses import dataclass
from agui_harness.store.memory_models import MemoryCurationRow


@dataclass
class CurationResult:
    status: str
    source_document_ids: list[str]
    curated_version: int


async def curate(self, user_id: str) -> CurationResult:
    async with AsyncSession(self.engine) as session:
        documents = list((await session.scalars(
            select(MemoryDocumentRow).where(
                MemoryDocumentRow.user_id == user_id,
                MemoryDocumentRow.status == "active",
            )
        )).all())
        summary = await self.summary_client.complete(
            f"Curate these memories without secrets: {[d.content for d in documents]}"
        )
        embedding = await self.summary_client.embed(summary)
        if len(embedding) != self.dimensions:
            raise ValueError(f"embedding must have {self.dimensions} dimensions")
        previous = list((await session.scalars(
            select(MemoryDocumentRow).where(
                MemoryDocumentRow.user_id == user_id,
                MemoryDocumentRow.title == "curated",
                MemoryDocumentRow.status == "active",
            )
        )).all())
        for document in previous:
            document.status = "superseded"
        version = max((d.version for d in previous), default=0) + 1
        curated = MemoryDocumentRow(
            id=uuid.uuid4().hex,
            user_id=user_id,
            thread_id=None,
            kind="note",
            title="curated",
            content=summary,
            version=version,
            status="active",
        )
        session.add(curated)
        session.add(MemoryEmbeddingRow(
            document_id=curated.id,
            version=version,
            embedding_model=self.embedding_model,
            embedding=embedding,
            content_hash=hashlib.sha256(summary.encode()).hexdigest(),
        ))
        session.add(MemoryCurationRow(
            id=uuid.uuid4().hex,
            user_id=user_id,
            model=self.embedding_model,
            input_refs=[d.id for d in documents],
            output_refs=[curated.id],
            status="done",
        ))
        await session.commit()
        return CurationResult("done", [d.id for d in documents], version)
```

Add `MemoryCurationRow` to `store/memory_models.py` with `id`, `user_id`, `model`, `input_refs`, `output_refs`, `status`, `started_at`, `finished_at`, and `error_code`. Add a `summary_client` protocol with `complete(prompt)` and `embed(text)`; the production implementation calls LiteLLM, while tests use a deterministic fake returning a fixed summary and a 1024-dimensional vector.

- [ ] **Step 4: Run curation tests**

Run: `.venv/bin/python -m pytest tests/integration/test_memory_curation.py -v`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/memory/curation.py src/agui_harness/temporal/curation_workflow.py tests/integration/test_memory_curation.py
git commit -m "feat: add daily memory curation"
```

---

### Task 12: Wire workers, HA deployment, fault tests, and documentation

**Files:**
- Create: `src/agui_harness/temporal/worker.py`
- Create: `deploy/temporal.yaml`
- Create: `deploy/cloudnativepg.yaml`
- Create: `scripts/ha_smoke.py`
- Modify: `README.md`
- Test: `tests/integration/test_ha_recovery.py`

**Interfaces:**
- Produces: production worker registration, two-replica deployment, CNPG synchronous storage, and HA acceptance checks.

- [ ] **Step 1: Write the failing worker and HA tests**

```python
import yaml
from agui_harness.temporal.worker import registered_workflows
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.cron import CronWorkflow
from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow


def test_worker_registers_all_workflows():
    assert set(registered_workflows()) == {AgentThreadWorkflow, CronWorkflow, MemoryCurationWorkflow}


def test_temporal_and_database_are_ha_ready():
    temporal = list(yaml.safe_load_all(open("deploy/temporal.yaml"))
    assert any(d["kind"] == "Deployment" and d["spec"]["replicas"] >= 2 for d in temporal)
    cnpg = yaml.safe_load(open("deploy/cloudnativepg.yaml"))
    assert cnpg["spec"]["instances"] == 2
    assert cnpg["spec"]["postgresql"]["synchronous"] is True
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `.venv/bin/python -m pytest tests/integration/test_ha_recovery.py -v`
Expected: FAIL with missing worker module and deployment files.

- [ ] **Step 3: Implement worker registration and HA manifests**

Create `temporal/worker.py`:

```python
from temporalio.client import Client
from temporalio.worker import Worker
from agui_harness.config import Settings
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.cron import CronWorkflow
from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.services import configure_services
from agui_harness.core.bootstrap import build_services


def registered_workflows():
    return [AgentThreadWorkflow, CronWorkflow, MemoryCurationWorkflow]


async def main(settings: Settings) -> None:
    runs, approvals, _ = build_services(settings)
    configure_services(runs, approvals)
    client = await Client.connect(settings.temporal_host, namespace=settings.temporal_namespace)
    worker = Worker(client, task_queue=settings.temporal_task_queue, workflows=registered_workflows(), activities=[execute_turn])
    await worker.run()


if __name__ == "__main__":
    import asyncio
    asyncio.run(main(Settings())
```

Create `deploy/temporal.yaml` with the following concrete resources (use the existing namespace and PostgreSQL secret):

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: {name: temporal-frontend}
spec:
  replicas: 2
  selector: {matchLabels: {app: temporal-frontend}}
  template:
    metadata: {labels: {app: temporal-frontend}}
    spec:
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
          - weight: 100
            podAffinityTerm:
              labelSelector:
                matchLabels: {app: temporal-frontend}
              topologyKey: kubernetes.io/hostname
      containers:
      - name: temporal
        image: temporalio/auto-setup:1.29.1
        env:
        - {name: DB, value: postgres}
        - {name: DB_PORT, value: "5432"}
        - {name: POSTGRES_USER, value: agui}
        - {name: POSTGRES_PWD, valueFrom: {secretKeyRef: {name: agui-postgres-credentials, key: password}}
        - {name: DBNAME, value: temporal}
        - {name: VISIBILITY_DBNAME, value: temporal_visibility}
        ports: [{containerPort: 7233}]
---
apiVersion: v1
kind: Service
metadata: {name: temporal-frontend}
spec:
  selector: {app: temporal-frontend}
  ports: [{port: 7233, targetPort: 7233}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: agui-harness-worker}
spec:
  replicas: 2
  selector: {matchLabels: {app: agui-harness-worker}}
  template:
    metadata: {labels: {app: agui-harness-worker}}
    spec:
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
          - weight: 100
            podAffinityTerm:
              labelSelector: {app: agui-harness-worker}
              topologyKey: kubernetes.io/hostname
      containers:
      - name: worker
        image: agui-harness-runner:local
        command: ["python", "-m", "agui_harness.temporal.worker"]
        env:
        - {name: AH_TEMPORAL_HOST, value: temporal-frontend:7233}
        - {name: AH_TEMPORAL_NAMESPACE, value: default}
        - {name: AH_TEMPORAL_TASK_QUEUE, value: agui-harness}
```

---
apiVersion: apps/v1
kind: Deployment
metadata: {name: agui-harness-control}
spec:
  replicas: 2
  selector: {matchLabels: {app: agui-harness-control}}
  template:
    metadata: {labels: {app: agui-harness-control}}
    spec:
      serviceAccountName: agui-harness-control
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
          - weight: 100
            podAffinityTerm:
              labelSelector: {app: agui-harness-control}
              topologyKey: kubernetes.io/hostname
      containers:
      - name: control
        image: agui-harness-control:local
        env:
        - {name: AH_DATABASE_URL, value: "postgresql+psycopg://agui@agui-postgres:5432/agui_harness"}
        - {name: AH_LITELLM_MASTER_KEY, value: "mock-master"}
        - {name: AH_LITELLM_BASE_URL, value: "http://litellm:4000"}
        - {name: AH_TEMPORAL_HOST, value: temporal-frontend:7233}
        - {name: AH_TEMPORAL_NAMESPACE, value: default}
        - {name: AH_TEMPORAL_TASK_QUEUE, value: agui-harness}
        - {name: AH_ALWAYS_ON_ENABLED, value: "true"}
```

Create `deploy/cloudnativepg.yaml`:

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: agui-postgres
spec:
  instances: 2
  postgresql:
    synchronous: true
  primaryUpdateStrategy: unsupervised
  storage:
    size: 10Gi
  bootstrap:
    initdb:
      database: agui_harness
      owner: agui
      secret:
        name: agui-postgres-credentials
```

Create `scripts/ha_smoke.py` with this complete fault-injection driver:

```python
import asyncio
import json
import os
import subprocess
import time
import uuid
import httpx


async def main():
    base_url = os.environ.get("AH_TEST_BASE_URL", "http://127.0.0.1:8000")
    payload = {
        "threadId": f"ha-{uuid.uuid4()}",
        "runId": f"run-{uuid.uuid4()}",
        "messages": [{"id": "m1", "role": "user", "content": "Say ok"}],
        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
    }
    started = time.monotonic()
    deleted = False
    events = []
    async with httpx.AsyncClient(trust_env=False, timeout=90) as client:
        async with client.stream("POST", f"{base_url}/v1/agui/runs", headers={"X-User-ID": "ha-test"}, json=payload) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data: "):
                    continue
                event = json.loads(line[6:])
                events.append(event)
                if event["type"] == "RUN_STARTED" and not deleted:
                    subprocess.run(["kubectl", "delete", "pod", "-l", "app=agui-harness-worker", "--wait=false"], check=True)
                    deleted = True
    elapsed = time.monotonic() - started
    assert deleted, "worker was not deleted"
    assert events[-1]["type"] == "RUN_FINISHED", events[-1]
    assert elapsed <= 60, f"takeover took {elapsed:.1f}s"
    assert len({event["runId"] for event in events if event.get("runId")}) == 1
    print(json.dumps({"status": "ok", "takeover_seconds": round(elapsed, 2)})


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 4: Run worker, deployment, and regression tests**

Run: `.venv/bin/python -m pytest tests/integration/test_ha_recovery.py tests --ignore=tests/e2e/test_cluster_smoke.py -q`
Expected: all tests pass.

- [ ] **Step 5: Document operations and commit**

Update README with Temporal/CloudNativePG installation, one-shot migration, feature flag, HA guarantees, webhook configuration, memory model/dimension, and exact `RTO ≤ 60s / RPO = 0` limits. Then run:

```bash
git add src/agui_harness/temporal/worker.py deploy/temporal.yaml deploy/cloudnativepg.yaml scripts/ha_smoke.py README.md tests/integration/test_ha_recovery.py
git commit -m "feat: deploy always-on Temporal HA architecture"
```

---

## Final Acceptance Sequence

1. `.venv/bin/python -m pytest tests --ignore=tests/e2e/test_cluster_smoke.py -q` — all tests pass.
2. Run the one-shot migration and verify `threads`, `runs`, `events`, `interrupts`, `execution_sessions`, and `credential_leases` counts and maximum event sequence.
3. Enable `AH_ALWAYS_ON_ENABLED=true` and run `scripts/ha_smoke.py`; takeover must complete within 60 seconds and reject old-worker writes.
4. Run `scripts/kind_e2e.sh` for both engines.
5. Run `scripts/live_smoke.py` for both engines with explicit `claude-default` and `codex-default` models.
6. Run `scripts/live_smoke.py` once with a follow-up, once with a cron trigger, and once with a duplicate webhook; assert exactly one execution for each unique event and no execution for the duplicate.
7. Run daily memory curation and assert the source remains, only the previous curated note is superseded, and every embedding has exactly 1024 dimensions.
8. Commit every task independently and run a final whole-branch review before pushing.
