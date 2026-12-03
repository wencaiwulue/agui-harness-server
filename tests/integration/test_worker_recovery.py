import asyncio
import os
from datetime import timedelta

import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agui_harness.config import Settings
from agui_harness.core.approval_service import ApprovalService
from agui_harness.core.run_service import RunService
from agui_harness.domain import (
    Engine,
    EngineEvent,
    RunKind,
    RunStatus,
    SessionSpec,
    ToolResult,
    WorkspaceLease,
)
from agui_harness.execution.native import NativeExecutionBackend
from agui_harness.store.inbox import InboxStore
from agui_harness.store.postgres import PostgresStore
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.client import dispatch_inbox_event
from agui_harness.temporal.services import configure_services
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.testing.fakes import FakeCredentialBroker
from agui_harness.workspace.pvc import PvcWorkspaceProvider


class Driver:
    def __init__(self, spec, store_factory, sandbox):
        self.spec = spec
        self.closed = False

    async def start_session(self, spec):
        self.spec = spec

    async def start_turn(self, command):
        yield EngineEvent("session_ref", {"reference": "native-recovery-1"})
        yield EngineEvent("approval_requested", {
            "interrupt_id": "i1", "engine_ref": "tool-1",
            "tool_call": {"id": "tool-1", "name": "write", "input": {"file_path": "a.txt", "content": "ok"}},
        })

    async def run(self, command):
        yield EngineEvent("session_ref", {"reference": command.native_session_ref})
        yield EngineEvent("completed")

    async def resolve_approval(self, run_id, decisions):
        yield EngineEvent("completed")

    async def cancel(self, run_id):
        return None

    async def close(self):
        self.closed = True


class Provider:
    def __init__(self):
        self.executions = 0
        self.destroyed = 0

    async def provision(self, lease: WorkspaceLease):
        return type("Handle", (), {"id": "sandbox-1"})()

    async def execute(self, handle, call):
        self.executions += 1
        return ToolResult({"content": [{"type": "text", "text": "ok"}]})

    async def destroy(self, handle):
        self.destroyed += 1


async def wait_for_status(store, run_id, expected):
    for _ in range(500):
        run = await store.get_run(run_id)
        if run and run.status == expected:
            return
        await asyncio.sleep(0.02)
    run = await store.get_run(run_id)
    raise AssertionError(f"Run {run_id} did not reach {expected}: {run}")


@pytest.mark.asyncio
async def test_resume_succeeds_after_original_worker_is_gone(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/recovery.db")
    await store.migrate()
    provider = Provider()
    settings = Settings(always_on_enabled=True, litellm_master_key="test")
    backend_a = NativeExecutionBackend("sqlite://unused", provider, driver_factory=Driver)
    runs_a = RunService(store, backend_a, FakeCredentialBroker(), PvcWorkspaceProvider("ah", {}), settings)
    ApprovalService(store, runs_a, backend_a, runs_a.credentials)
    first = await runs_a.start_prompt("alice", {
        "threadId": "thread-recovery", "runId": "run-prompt",
        "messages": [{"role": "user", "content": "write"}],
        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
    }, "hash-1")
    await wait_for_status(store, first.id, RunStatus.INTERRUPTED)

    # The replacement Worker shares durable state but has no driver/session cache.
    backend_b = NativeExecutionBackend("sqlite://unused", provider, driver_factory=Driver)
    credentials_b = FakeCredentialBroker()
    runs_b = RunService(store, backend_b, credentials_b, PvcWorkspaceProvider("ah", {}), settings)
    approvals_b = ApprovalService(store, runs_b, backend_b, credentials_b)
    second = await approvals_b.start_resume("alice", {
        "threadId": "thread-recovery", "runId": "run-resume", "messages": [], "forwardedProps": {},
        "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}],
    }, "hash-2")
    await wait_for_status(store, second.id, RunStatus.SUCCEEDED)
    assert second.generation == first.generation + 1
    assert second.native_session_ref == "native-recovery-1"
    assert provider.executions == 1
    await store.close()


@pytest.mark.asyncio
async def test_active_turn_recovers_from_durable_session_checkpoint(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/active-recovery.db")
    await store.migrate()
    thread = await store.create_thread(
        "thread-active", "alice", "alice:default", Engine.CLAUDE_CODE, None,
    )
    run = await store.begin_turn(
        "run-active", thread.id, RunKind.PROMPT, "hash-active",
    )
    await store.allocate_execution_token(run.id)
    old_credentials = FakeCredentialBroker()
    old_lease = await old_credentials.issue({"user_id": "alice"})
    spec = SessionSpec(
        thread_id=thread.id,
        user_id="alice",
        engine=Engine.CLAUDE_CODE,
        workspace_path="/workspaces/default",
        home_path="/home/harness",
        pvc_name="ah-alice",
        model=None,
        lease=old_lease,
        native_session_ref="native-active",
    )
    provider = Provider()
    backend_a = NativeExecutionBackend("sqlite://unused", provider, driver_factory=Driver)
    session = await backend_a.ensure_session(spec)
    await store.create_execution_session(
        session.id,
        session.backend_ref,
        session.native_session_ref,
        session.runner_url,
        "",
        thread.id,
        thread.user_id,
        thread.engine,
        spec.workspace_path,
        spec.home_path,
        spec.pvc_name,
        spec.model,
        old_lease,
    )
    await store.set_run_status(run.id, RunStatus.RUNNING)

    backend_b = NativeExecutionBackend("sqlite://unused", provider, driver_factory=Driver)
    runs_b = RunService(
        store,
        backend_b,
        FakeCredentialBroker(),
        PvcWorkspaceProvider("ah", {}),
        Settings(always_on_enabled=True, litellm_master_key="test"),
    )
    recovered = await runs_b.recover_active_turn(run.id, "alice")
    assert recovered.id == run.id
    await wait_for_status(store, run.id, RunStatus.SUCCEEDED)
    assert provider.executions == 0
    await store.close()


async def submit(store, client, request):
    inbox = InboxStore(store)
    event, _ = await inbox.create_ag_ui_event(
        user_id="alice",
        thread_id=request["threadId"],
        run_id=request["runId"],
        event_type="resume" if request.get("resume") else "prompt",
        raw_request=request,
    )
    await dispatch_inbox_event(client, AgentThreadWorkflow, event, inbox, "recovery")
    return event


@pytest.mark.skipif(
    os.environ.get("AH_RUN_POSTGRES_TESTS") != "1",
    reason="Set AH_RUN_POSTGRES_TESTS=1 to run PostgreSQL integration tests",
)
@pytest.mark.asyncio
async def test_temporal_resume_succeeds_on_replacement_worker(postgres_url):
    store = PostgresStore(postgres_url)
    await store.migrate()
    await store.create_thread(
        "thread-recovery", "alice", "alice:default", Engine.CLAUDE_CODE, None,
    )
    provider = Provider()
    settings = Settings(always_on_enabled=True, litellm_master_key="test")
    try:
        async with await WorkflowEnvironment.start_time_skipping() as env:
            recovery_started: float | None = None
            for phase in ("original", "replacement"):
                backend = NativeExecutionBackend(postgres_url, provider, driver_factory=Driver)
                credentials = FakeCredentialBroker()
                runs = RunService(
                    store,
                    backend,
                    credentials,
                    PvcWorkspaceProvider("ah", {}),
                    settings,
                )
                approvals = ApprovalService(store, runs, backend, credentials)
                configure_services(runs, approvals, InboxStore(store), env.client, "recovery")
                async with Worker(
                    env.client,
                    task_queue="recovery",
                    workflows=[AgentThreadWorkflow],
                    activities=[execute_turn],
                    identity=f"{phase}-worker",
                    max_cached_workflows=0,
                    sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),
                ):
                    if phase == "original":
                        await submit(store, env.client, {
                            "threadId": "thread-recovery",
                            "runId": "run-prompt",
                            "messages": [{"role": "user", "content": "write"}],
                            "forwardedProps": {"engine": "claude_code", "workspace": "default"},
                        })
                        await wait_for_status(store, "run-prompt", RunStatus.INTERRUPTED)
                        handle = env.client.get_workflow_handle("alice:thread-recovery")
                        for _ in range(100):
                            if await handle.query("last_status") == RunStatus.INTERRUPTED.value:
                                break
                            await asyncio.sleep(0.02)
                        else:
                            raise AssertionError("Original Turn Activity did not finish")
                        recovery_started = asyncio.get_running_loop().time()
                    else:
                        resume_event = await submit(store, env.client, {
                            "threadId": "thread-recovery",
                            "runId": "run-resume",
                            "messages": [],
                            "forwardedProps": {},
                            "resume": [{
                                "interrupt_id": "i1",
                                "status": "resolved",
                                "payload": {"approved": True},
                            }],
                        })
                        try:
                            await env.sleep(timedelta(seconds=2))
                            await wait_for_status(store, "run-resume", RunStatus.SUCCEEDED)
                            assert recovery_started is not None
                            recovery_seconds = asyncio.get_running_loop().time() - recovery_started
                            assert recovery_seconds <= 60
                        except AssertionError:
                            inbox_state = await InboxStore(store).get_event(resume_event["event_id"])
                            history = [event async for event in handle.fetch_history_events()]
                            raise AssertionError(
                                f"Resume failed: inbox={inbox_state}, history={history[-8:]}"
                            )
            handle = env.client.get_workflow_handle("alice:thread-recovery")
            await handle.cancel()

        resumed = await store.get_run("run-resume")
        assert resumed is not None
        assert resumed.native_session_ref == "native-recovery-1"
        assert provider.executions == 1
    finally:
        await store.close()
