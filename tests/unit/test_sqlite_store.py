from datetime import UTC, datetime, timedelta

import pytest

from agui_harness.domain import (
    CredentialLease,
    Engine,
    ExecutionSessionStatus,
    RunKind,
    RunStatus,
)
from agui_harness.errors import HarnessError
from agui_harness.store.models import CredentialLeaseRow, ExecutionSessionRow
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
    await store.close()


@pytest.mark.asyncio
async def test_begin_turn_advances_generation(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/generations.db")
    await store.migrate()
    thread = await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)

    first = await store.begin_turn("r1", thread.id, RunKind.PROMPT, "h1")
    second = await store.begin_turn("r2", thread.id, RunKind.PROMPT, "h2")
    replay = await store.begin_turn("r2", thread.id, RunKind.PROMPT, "h2")

    assert first.generation == 1
    assert second.generation == 2
    assert replay.generation == 2
    await store.close()


@pytest.mark.asyncio
async def test_count_active_runs(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    thread1 = await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    thread2 = await store.create_thread("t2", "bob", "w1", Engine.CLAUDE_CODE, None)
    thread3 = await store.create_thread("t3", "alice", "w1", Engine.CLAUDE_CODE, None)

    await store.create_run("r1", thread1.id, RunKind.PROMPT, "h1")
    await store.create_run("r2", thread1.id, RunKind.PROMPT, "h2")
    await store.create_run("r3", thread2.id, RunKind.PROMPT, "h3")
    await store.create_run("r4", thread3.id, RunKind.PROMPT, "h4")

    assert await store.count_active_runs("alice") == 3
    assert await store.count_active_runs("bob") == 1
    assert await store.count_active_runs("charlie") == 0

    await store.set_run_status("r1", RunStatus.SUCCEEDED)
    await store.set_run_status("r2", RunStatus.RUNNING)

    assert await store.count_active_runs("alice") == 2

    await store.close()


@pytest.mark.asyncio
async def test_list_events_run_id_filter(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    thread = await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    run1 = await store.create_run("r1", thread.id, RunKind.PROMPT, "h1")
    run2 = await store.create_run("r2", thread.id, RunKind.PROMPT, "h2")

    await store.append_event(run1, "E1", {})
    await store.append_event(run2, "E2", {})
    await store.append_event(run1, "E3", {})
    await store.append_event(run2, "E4", {})

    all_events = await store.list_events(thread.id)
    assert len(all_events) == 4

    run1_events = await store.list_events(thread.id, run_id=run1.id)
    assert len(run1_events) == 2
    assert {e.type for e in run1_events} == {"E1", "E3"}

    run2_events = await store.list_events(thread.id, run_id=run2.id)
    assert len(run2_events) == 2
    assert {e.type for e in run2_events} == {"E2", "E4"}

    await store.close()


@pytest.mark.asyncio
async def test_execution_session_lifecycle(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    lease = CredentialLease(
        provider_ref="ref-1",
        endpoint="https://api.example.com",
        token="secret-token-123",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )

    session = await store.create_execution_session(
        "sess-1",
        "backend-1",
        "native-1",
        "https://runner.example.com",
        "runner-token-456",
        "t1",
        "alice",
        Engine.CLAUDE_CODE,
        "/workspace",
        "/home",
        "pvc-1",
        "claude-3",
        lease,
    )

    assert session.id == "sess-1"
    assert session.backend_ref == "backend-1"
    assert session.native_session_ref == "native-1"
    assert session.runner_url == "https://runner.example.com"
    assert session.runner_token == "runner-token-456"
    assert session.spec.thread_id == "t1"
    assert session.spec.lease.provider_ref == "ref-1"
    assert session.spec.lease.endpoint == "https://api.example.com"
    assert session.spec.lease.token == "secret-token-123"

    with pytest.raises(HarnessError) as error:
        await store.complete_execution_session("nonexistent", ExecutionSessionStatus.STOPPED)
    assert error.value.http_status == 404

    await store.complete_execution_session("sess-1", ExecutionSessionStatus.STOPPED)

    await store.close()


@pytest.mark.asyncio
async def test_no_tokens_or_dummies_in_database(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)

    lease = CredentialLease(
        provider_ref="ref-1",
        endpoint="https://api.example.com",
        token="secret-token-123",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )

    await store.create_execution_session(
        "sess-1",
        "backend-1",
        "native-1",
        "https://runner.example.com",
        "runner-token-456",
        "t1",
        "alice",
        Engine.CLAUDE_CODE,
        "/workspace",
        "/home",
        "pvc-1",
        "claude-3",
        lease,
    )

    await store.create_lease(
        "lease-1",
        "ref-2",
        "https://api2.example.com",
        datetime.now(UTC) + timedelta(hours=1),
        "t1",
    )

    from sqlalchemy import select, text
    from sqlalchemy.ext.asyncio import AsyncSession

    async with AsyncSession(store.engine) as session, session.begin():
        result = await session.execute(select(ExecutionSessionRow))
        rows = result.scalars().all()
        assert len(rows) == 1
        assert not hasattr(rows[0], "runner_token")

        result = await session.execute(select(CredentialLeaseRow))
        rows = result.scalars().all()
        assert len(rows) == 1
        assert not hasattr(rows[0], "token")
        assert rows[0].provider_ref == "ref-2"

    async with store.engine.connect() as conn:
        result = await conn.execute(text("SELECT * FROM execution_sessions"))
        cols = list(result.keys())
        assert "runner_token" not in cols

        result = await conn.execute(text("SELECT * FROM credential_leases"))
        cols = list(result.keys())
        assert "token" not in cols

    await store.close()


@pytest.mark.asyncio
async def test_lease_preservation_and_revocation(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    expires1 = datetime.now(UTC) + timedelta(hours=1)
    expires2 = datetime.now(UTC) + timedelta(hours=2)

    await store.create_thread("thread-1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_thread("thread-2", "bob", "w2", Engine.CLAUDE_CODE, None)

    await store.create_lease("lease-1", "ref-1", "https://api1.example.com", expires1, "thread-1")
    await store.create_lease("lease-2", "ref-2", "https://api2.example.com", expires2, "thread-1")
    await store.create_lease("lease-3", "ref-3", "https://api3.example.com", expires2, "thread-2")

    active = await store.active_leases()
    assert {lease.provider_ref for lease in active} == {"lease-1", "lease-2", "lease-3"}

    with pytest.raises(HarnessError) as error:
        await store.revoke_lease("nonexistent")
    assert error.value.http_status == 404

    await store.revoke_lease("lease-2")

    active = await store.active_leases()
    assert {lease.provider_ref for lease in active} == {"lease-1", "lease-3"}

    await store.revoke_lease("lease-1")
    await store.revoke_lease("lease-3")

    active = await store.active_leases()
    assert active == []

    await store.close()
