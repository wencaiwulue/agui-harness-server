import pytest


@pytest.mark.asyncio
async def test_restart_invalidates_active_work_without_replaying(recovery, store, fake_execution):
    from datetime import datetime, timedelta, timezone
    from agui_harness.domain import Engine, RunKind, RunStatus, CredentialLease

    await store.create_thread("active-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("active-run", "active-thread", RunKind.PROMPT, "active-hash")
    await store.set_run_status("active-run", RunStatus.RUNNING)

    lease = CredentialLease("lease-1", "http://endpoint", "token", datetime.now(timezone.utc) + timedelta(minutes=15))
    await store.create_execution_session(
        "exec-active", "kubernetes_gvisor", "pod-active", "http://runner", "runner-token",
        "active-thread", "alice", Engine.CLAUDE_CODE, "/workspace", "/home", "pvc-1", None, lease
    )

    await recovery.reconcile()

    run = await store.get_run("active-run")
    assert run.status.value == "failed"
    assert run.error_code == "EXECUTION_LOST"
    assert fake_execution.close_calls >= 1
    resumed = await store.open_interrupts("active-thread")
    assert resumed == []


@pytest.mark.asyncio
async def test_restart_handles_queued_runs(recovery, store):
    from agui_harness.domain import Engine, RunKind, RunStatus

    await store.create_thread("queued-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("queued-run", "queued-thread", RunKind.PROMPT, "queued-hash")
    await store.set_run_status("queued-run", RunStatus.QUEUED)

    await recovery.reconcile()

    run = await store.get_run("queued-run")
    assert run.status.value == "failed"
    assert run.error_code == "EXECUTION_LOST"


@pytest.mark.asyncio
async def test_restart_invalidates_open_interrupts(recovery, store):
    from agui_harness.domain import Engine, RunKind, RunStatus

    await store.create_thread("interrupt-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("interrupt-run", "interrupt-thread", RunKind.PROMPT, "interrupt-hash")
    await store.create_interrupt("i1", "interrupt-thread", "interrupt-run", "tc1", "engine-ref", {"tool": "write"}, 300)

    await recovery.reconcile()

    interrupts = await store.open_interrupts("interrupt-thread")
    assert interrupts == []
    all_interrupts = await store.get_interrupts("interrupt-thread")
    assert len(all_interrupts) == 1
    assert all_interrupts[0].status.value == "invalidated"


@pytest.mark.asyncio
async def test_restart_revokes_active_leases(recovery, store):
    from datetime import datetime, timedelta, timezone

    await store.create_lease("lease-1", "provider-ref", "http://endpoint", datetime.now(timezone.utc) + timedelta(minutes=15))

    # Verify lease is active before recovery
    active_leases_before = await store.active_leases()
    assert "lease-1" in active_leases_before

    await recovery.reconcile()

    # Verify lease is no longer active after recovery
    active_leases_after = await store.active_leases()
    assert "lease-1" not in active_leases_after


@pytest.mark.asyncio
async def test_restart_preserves_completed_runs(recovery, store):
    from agui_harness.domain import Engine, RunKind, RunStatus

    await store.create_thread("completed-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("succeeded-run", "completed-thread", RunKind.PROMPT, "succeeded-hash")
    await store.set_run_status("succeeded-run", RunStatus.SUCCEEDED)
    await store.create_run("failed-run", "completed-thread", RunKind.PROMPT, "failed-hash")
    await store.set_run_status("failed-run", RunStatus.FAILED)
    await store.create_run("cancelled-run", "completed-thread", RunKind.PROMPT, "cancelled-hash")
    await store.set_run_status("cancelled-run", RunStatus.CANCELLED)
    await store.create_run("interrupted-run", "completed-thread", RunKind.PROMPT, "interrupted-hash")
    await store.set_run_status("interrupted-run", RunStatus.INTERRUPTED)

    await recovery.reconcile()

    assert (await store.get_run("succeeded-run")).status == RunStatus.SUCCEEDED
    assert (await store.get_run("failed-run")).status == RunStatus.FAILED
    assert (await store.get_run("cancelled-run")).status == RunStatus.CANCELLED
    assert (await store.get_run("interrupted-run")).status == RunStatus.INTERRUPTED
