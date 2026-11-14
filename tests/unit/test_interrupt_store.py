import pytest
from datetime import datetime, timedelta, timezone
from agui_harness.domain import Engine, InterruptStatus, RunKind, CredentialLease
from agui_harness.errors import HarnessError
from agui_harness.store.sqlite import SQLiteStore


@pytest.mark.asyncio
async def test_interrupt_resolves_only_once(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {"approved": None}, 900)
    await store.resolve_interrupt("i1", "r2", InterruptStatus.RESOLVED, {"approved": True})
    with pytest.raises(HarnessError) as error:
        await store.resolve_interrupt("i1", "r3", InterruptStatus.RESOLVED, {"approved": False})
    assert error.value.http_status == 409
    await store.close()


@pytest.mark.asyncio
async def test_open_interrupts_must_all_be_returned(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")
    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {}, 900)
    await store.create_interrupt("i2", "t1", "r1", "tc2", "engine-2", {}, 900)
    assert {item.id for item in await store.open_interrupts("t1")} == {"i1", "i2"}
    await store.close()


@pytest.mark.asyncio
async def test_expire_open_interrupts(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")

    # Create one interrupt that's already expired
    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {}, 0)
    # Create one that's not expired
    await store.create_interrupt("i2", "t1", "r1", "tc2", "engine-2", {}, 3600)

    now = datetime.now(timezone.utc)
    expired = await store.expire_open_interrupts(now)
    assert len(expired) == 1
    assert expired[0].id == "i1"
    assert expired[0].status == InterruptStatus.EXPIRED

    # Verify only i2 remains open
    open_remaining = await store.open_interrupts("t1")
    assert len(open_remaining) == 1
    assert open_remaining[0].id == "i2"
    await store.close()


@pytest.mark.asyncio
async def test_invalidate_open_interrupts(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_thread("t2", "bob", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("r1", "t1", RunKind.PROMPT, "hash")

    await store.create_interrupt("i1", "t1", "r1", "tc1", "engine-1", {}, 900)
    await store.create_interrupt("i2", "t1", "r1", "tc2", "engine-2", {}, 900)
    await store.create_interrupt("i3", "t2", "r1", "tc3", "engine-3", {}, 900)

    invalidated = await store.invalidate_open_interrupts("t1")
    assert len(invalidated) == 2
    assert {i.id for i in invalidated} == {"i1", "i2"}
    assert all(i.status == InterruptStatus.INVALIDATED for i in invalidated)

    # Verify t1 has no open interrupts, t2 still has i3
    assert len(await store.open_interrupts("t1")) == 0
    assert len(await store.open_interrupts("t2")) == 1
    await store.close()


@pytest.mark.asyncio
async def test_active_execution_sessions_returns_active_rows(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    lease = CredentialLease(
        provider_ref="ref-1",
        endpoint="https://api.example.com",
        token="secret-token-123",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    # Create an active (uncleaned) session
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

    active = await store.active_execution_sessions()
    assert len(active) == 1
    assert active[0].id == "sess-1"
    assert active[0].backend_ref == "backend-1"
    assert active[0].native_session_ref == "native-1"
    assert active[0].runner_url == "https://runner.example.com"
    assert active[0].runner_token is None  # No secrets in recovery
    assert active[0].spec.thread_id == "t1"
    assert active[0].spec.user_id == "alice"
    assert active[0].spec.engine == Engine.CLAUDE_CODE
    assert active[0].spec.workspace_path == "/workspace"
    assert active[0].spec.home_path == "/home"
    assert active[0].spec.pvc_name == "pvc-1"
    assert active[0].spec.model == "claude-3"
    assert active[0].spec.lease is None  # No secrets in recovery

    await store.close()


@pytest.mark.asyncio
async def test_active_execution_sessions_excludes_cleaned_rows(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    lease = CredentialLease(
        provider_ref="ref-1",
        endpoint="https://api.example.com",
        token="secret-token-123",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    # Create and immediately clean up a session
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
    await store.complete_execution_session("sess-1")

    active = await store.active_execution_sessions()
    assert len(active) == 0

    await store.close()


@pytest.mark.asyncio
async def test_active_execution_sessions_no_dummy_secrets(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()

    lease = CredentialLease(
        provider_ref="ref-1",
        endpoint="https://api.example.com",
        token="secret-token-123",
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    await store.create_execution_session(
        "sess-1",
        "backend-1",
        None,
        "https://runner.example.com",
        "runner-token-456",
        "t1",
        "alice",
        Engine.CLAUDE_CODE,
        "/workspace",
        "/home",
        "pvc-1",
        None,
        lease,
    )

    active = await store.active_execution_sessions()
    session = active[0]

    # Verify no dummy tokens - explicitly None
    assert session.runner_token is None
    assert session.spec.lease is None

    # Verify no accidental secrets in string fields
    assert "secret" not in session.runner_url
    assert session.backend_ref == "backend-1"

    await store.close()
