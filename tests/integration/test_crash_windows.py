import asyncio
import os
from dataclasses import replace

import pytest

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
)
from agui_harness.errors import HarnessError
from agui_harness.execution.native import NativeExecutionBackend
from agui_harness.store.postgres import PostgresStore
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.testing.fakes import FakeCredentialBroker
from agui_harness.workspace.pvc import PvcWorkspaceProvider


class Driver:
    def __init__(self, spec, store_factory, sandbox):
        self.spec = spec

    async def run(self, command):
        yield EngineEvent("session_ref", {"reference": command.native_session_ref})
        yield EngineEvent("completed")

    async def cancel(self, run_id):
        return None

    async def close(self):
        return None


class Provider:
    def __init__(self):
        self.executions = 0

    async def provision(self, lease):
        return type("Handle", (), {"id": "sandbox-crash"})()

    async def execute(self, handle, call):
        self.executions += 1
        return ToolResult({"content": [{"type": "text", "text": "ok"}]})

    async def destroy(self, handle):
        return None


def services(store, provider):
    backend = NativeExecutionBackend("sqlite://unused", provider, driver_factory=Driver)
    credentials = FakeCredentialBroker()
    runs = RunService(
        store,
        backend,
        credentials,
        PvcWorkspaceProvider("ah", {}),
        Settings(always_on_enabled=True, litellm_master_key="test"),
    )
    return runs, ApprovalService(store, runs, backend, credentials)


async def wait_for_status(store, run_id, expected):
    for _ in range(100):
        run = await store.get_run(run_id)
        if run and run.status == expected:
            return
        await asyncio.sleep(0.02)
    run = await store.get_run(run_id)
    raise AssertionError(f"Run {run_id} did not reach {expected}: {run}")


async def create_crash_boundary(store, point, id_suffix=""):
    thread = await store.create_thread(
        f"thread-crash{id_suffix}", "alice", "alice:default", Engine.CLAUDE_CODE, None,
    )
    run = await store.begin_turn(
        f"run-crash{id_suffix}", thread.id, RunKind.PROMPT, "hash-crash",
    )
    token = await store.allocate_execution_token(run.id)
    credentials = FakeCredentialBroker()
    lease = await credentials.issue({"user_id": "alice"})
    lease = replace(lease, provider_ref=f"{lease.provider_ref}{id_suffix}")
    await store.create_lease(
        lease.provider_ref, lease.provider_ref, lease.endpoint, lease.expires_at, thread.id,
    )
    spec = SessionSpec(
        thread_id=thread.id,
        user_id=thread.user_id,
        engine=thread.engine,
        workspace_path="/workspaces/default",
        home_path="/home/harness",
        pvc_name="ah-alice",
        model=None,
        lease=lease,
        native_session_ref=f"native-{point}",
    )
    backend = NativeExecutionBackend("sqlite://unused", Provider(), driver_factory=Driver)
    session = await backend.ensure_session(spec)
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
        lease,
    )
    if point == "before_approval":
        await store.set_run_status(run.id, RunStatus.RUNNING)
        persisted = await store.get_run(run.id)
        assert persisted is not None
        return persisted

    await store.request_approval(
        run.id,
        session.native_session_ref,
        "tool-1",
        "bash",
        {"command": "pwd"},
        True,
        f"i1{id_suffix}",
        token,
        [],
    )
    await store.revoke_lease(lease.provider_ref)
    record = await store.get_tool_call(thread.id, "tool-1")
    assert record is not None
    if point in {"before_dispatch", "after_result"}:
        await store.begin_tool_execution(record.call, token)
    if point == "after_result":
        await store.commit_tool_result(record.call, ToolResult({"content": "ok"}), token)
    persisted = await store.get_run(run.id)
    assert persisted is not None
    return persisted


@pytest.mark.parametrize("point", [
    "before_approval", "after_approval", "before_dispatch", "after_result",
])
@pytest.mark.asyncio
async def test_replacement_recovers_each_crash_window(tmp_path, point):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/{point}.db")
    await store.migrate()
    provider = Provider()
    try:
        run = await create_crash_boundary(store, point)
        if point == "after_result":
            # The side effect happened before the result commit and Worker loss.
            provider.executions = 1
        runs, approvals = services(store, provider)

        if point == "before_approval":
            await runs.recover_active_turn(run.id, "alice")
            await wait_for_status(store, run.id, RunStatus.SUCCEEDED)
            assert provider.executions == 0
            return

        resume_request = {
            "threadId": run.thread_id,
            "runId": "run-resume",
            "messages": [],
            "forwardedProps": {},
            "resume": [{
                "interrupt_id": "i1",
                "status": "resolved",
                "payload": {"approved": True},
            }],
        }
        if point == "before_dispatch":
            with pytest.raises(HarnessError) as error:
                await approvals.start_resume("alice", resume_request, "hash-resume")
            assert error.value.code == "EXECUTION_UNKNOWN"
            failed = await store.get_run("run-resume")
            assert failed is not None
            assert failed.status == RunStatus.FAILED
            assert failed.error_code == "EXECUTION_UNKNOWN"
            assert provider.executions == 0
            return

        resumed = await approvals.start_resume("alice", resume_request, "hash-resume")
        await wait_for_status(store, resumed.id, RunStatus.SUCCEEDED)
        assert provider.executions == 1
    finally:
        await store.close()


@pytest.mark.skipif(
    os.environ.get("AH_RUN_POSTGRES_TESTS") != "1",
    reason="Set AH_RUN_POSTGRES_TESTS=1 to run PostgreSQL integration tests",
)
@pytest.mark.parametrize("point", [
    "before_approval", "after_approval", "before_dispatch", "after_result",
])
@pytest.mark.asyncio
async def test_recovery_boundary_is_durable_in_postgres(postgres_url, point):
    store = PostgresStore(postgres_url)
    await store.migrate()
    try:
        run = await create_crash_boundary(store, point, f"-{point}")
        boundary = await store.read_recovery_boundary(run.thread_id)
        assert boundary.run_id == run.id
        assert boundary.generation == 1
        assert boundary.execution_token == run.execution_token
        record = await store.get_tool_call(run.thread_id, "tool-1")
        if point == "before_approval":
            assert record is None
        elif point == "after_result":
            assert record is not None
            assert record.status == "SUCCEEDED"
    finally:
        await store.close()
