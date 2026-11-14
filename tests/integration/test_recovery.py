import pytest
import asyncio
from datetime import datetime, timedelta, timezone


@pytest.mark.asyncio
async def test_restart_invalidates_active_work_without_replaying(recovery, store, fake_execution, fake_credentials):
    from agui_harness.domain import Engine, RunKind, RunStatus, CredentialLease

    await store.create_thread("active-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("active-run", "active-thread", RunKind.PROMPT, "active-hash")
    await store.set_run_status("active-run", RunStatus.RUNNING)

    lease = CredentialLease("lease-1", "http://endpoint", "token", datetime.now(timezone.utc) + timedelta(minutes=15))
    await store.create_execution_session(
        "exec-active", "kubernetes_gvisor", "pod-active", "http://runner", "runner-token",
        "active-thread", "alice", Engine.CLAUDE_CODE, "/workspace", "/home", "pvc-1", None, lease
    )
    await store.create_lease("lease-1", "provider-ref", "http://endpoint", datetime.now(timezone.utc) + timedelta(minutes=15))

    await recovery.reconcile()

    run = await store.get_run("active-run")
    assert run.status.value == "failed"
    assert run.error_code == "EXECUTION_LOST"
    assert fake_execution.close_calls >= 1
    assert fake_credentials.revoke_calls >= 1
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
async def test_restart_revokes_active_leases(recovery, store, fake_credentials):
    await store.create_lease("lease-1", "provider-ref", "http://endpoint", datetime.now(timezone.utc) + timedelta(minutes=15))

    # Verify lease is active before recovery
    active_leases_before = await store.active_leases()
    assert len(active_leases_before) == 1
    assert active_leases_before[0].provider_ref == "lease-1"

    await recovery.reconcile()

    # Verify lease is no longer active after recovery and revoke was called
    active_leases_after = await store.active_leases()
    assert len(active_leases_after) == 0
    assert fake_credentials.revoke_calls >= 1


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


@pytest.mark.asyncio
async def test_execution_deadline_enforcement(recovery, store, fake_execution, fake_credentials, settings):
    from agui_harness.domain import Engine, RunKind, RunStatus, CredentialLease

    settings.run_timeout_seconds = 0  # Immediate timeout for test
    recovery._execution_deadline_interval = 0.1  # Fast check interval

    await store.create_thread("timeout-thread", "alice", "w1", Engine.CLAUDE_CODE, None)
    await store.create_run("timeout-run", "timeout-thread", RunKind.PROMPT, "timeout-hash")

    # Create execution session and lease
    lease = CredentialLease("lease-timeout", "http://endpoint", "token", datetime.now(timezone.utc) + timedelta(minutes=15))
    await store.create_execution_session(
        "exec-timeout", "kubernetes_gvisor", "pod-timeout", "http://runner", "runner-token",
        "timeout-thread", "alice", Engine.CLAUDE_CODE, "/workspace", "/home", "pvc-1", None, lease
    )
    await store.create_lease("lease-timeout", "provider-ref", "http://endpoint", datetime.now(timezone.utc) + timedelta(minutes=15))

    # Manually create the Run object with started_at in the past and call _handle_run_timeout directly
    from agui_harness.domain import Run
    run = Run(
        id="timeout-run",
        thread_id="timeout-thread",
        status=RunStatus.RUNNING,
        request_hash="timeout-hash",
        error_code=None,
        started_at=datetime.now(timezone.utc) - timedelta(seconds=2)
    )

    # Run the timeout handler directly
    await recovery._handle_run_timeout(run)

    # Verify the run was timed out
    updated_run = await store.get_run("timeout-run")
    assert updated_run.status == RunStatus.FAILED
    assert updated_run.error_code == "EXECUTION_TIMEOUT"
    assert fake_execution.close_calls >= 1
    assert fake_credentials.revoke_calls >= 1


@pytest.mark.asyncio
async def test_background_task_lifecycle(recovery, store):
    # Start tasks
    await recovery.start_background_tasks()
    assert recovery._running
    assert recovery._approval_expiry_task is not None
    assert recovery._execution_deadline_task is not None

    # Starting again should be idempotent
    approval_task_before = recovery._approval_expiry_task
    deadline_task_before = recovery._execution_deadline_task
    await recovery.start_background_tasks()
    assert recovery._approval_expiry_task is approval_task_before
    assert recovery._execution_deadline_task is deadline_task_before

    # Stop tasks
    await recovery.stop_background_tasks()
    assert not recovery._running
    assert recovery._approval_expiry_task is None
    assert recovery._execution_deadline_task is None


@pytest.mark.asyncio
async def test_bootstrap_creates_real_services(settings):
    from agui_harness.core.bootstrap import build_services
    from agui_harness.core.recovery import RecoveryService
    from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend

    settings.litellm_master_key = "test-key"
    runs, approvals, recovery = build_services(settings)

    assert recovery is not None
    assert isinstance(recovery, RecoveryService)
    assert runs.execution is not None
    assert isinstance(runs.execution, KubernetesGVisorBackend)
    assert approvals.execution is not None
    assert isinstance(approvals.execution, KubernetesGVisorBackend)
