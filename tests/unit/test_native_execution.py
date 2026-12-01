import asyncio
import uuid
from dataclasses import replace

import pytest
from claude_agent_sdk import project_key_for_directory

from agui_harness.domain import ApprovalDecision, EngineEvent
from agui_harness.execution.native import NativeExecutionBackend
from agui_harness.harness.native_claude import NativeClaudeDriver
from agui_harness.harness.tools import NATIVE_ID


class FakeStore:
    def __init__(self):
        self.project_keys = []
        self.closed = False

    def __call__(self, project_key):
        self.project_keys.append(project_key)
        return self

    async def close(self):
        self.closed = True


class FakeSandbox:
    def __init__(self):
        self.cancelled = []
        self.closed = False

    async def execute(self, tool, input, idempotency_key):
        return {"content": [{"type": "text", "text": "ok"}], "is_error": False}

    async def cancel(self, key):
        self.cancelled.append(key)
        return True

    async def close(self):
        self.closed = True


class FakeDriver:
    def __init__(self, spec, store_factory, sandbox):
        self.spec = spec
        self.sandbox = sandbox
        self.closed = False
        self.cancelled = False

    async def start_session(self, spec):
        self.spec = spec

    async def start_turn(self, command):
        yield EngineEvent("session_ref", {"reference": str(uuid.uuid4())})
        yield EngineEvent("completed")

    async def resolve_approval(self, run_id, decisions):
        yield EngineEvent("completed")

    async def cancel(self, run_id):
        self.cancelled = True
        await self.sandbox.cancel("session:tool-1")

    async def close(self):
        self.closed = True
        await self.sandbox.close()


class FakeProvider:
    def __init__(self):
        self.ensure_calls = 0
        self.closed = []

    async def ensure_session(self, spec):
        self.ensure_calls += 1
        raise AssertionError("No Sandbox should be provisioned before a real tool call")

    async def close(self, session):
        self.closed.append(session)


def test_native_driver_uses_external_store_virtual_cwd_and_harness_only_token(session_spec):
    store = FakeStore()
    sandbox = FakeSandbox()
    driver = NativeClaudeDriver(session_spec, store, sandbox)
    options = driver.options()
    assert options.tools == []
    assert options.strict_mcp_config is True
    assert options.include_partial_messages is True
    assert options.plugins == []
    assert options.skills == []
    assert options.env["ANTHROPIC_AUTH_TOKEN"] == session_spec.lease.token
    assert options.env["ANTHROPIC_BASE_URL"] == session_spec.lease.endpoint
    assert driver.virtual_cwd.as_posix() != session_spec.workspace_path
    assert store.project_keys == [project_key_for_directory(driver.virtual_cwd)]
    assert options.can_use_tool == driver._can_use_tool

    resumed = replace(session_spec, native_session_ref=str(uuid.uuid4()))
    resumed_driver = NativeClaudeDriver(resumed, store, sandbox)
    assert resumed_driver.options().resume == resumed.native_session_ref


@pytest.mark.asyncio
async def test_native_driver_cancel_cancels_pending_sandbox_tool(session_spec):
    sandbox = FakeSandbox()
    driver = NativeClaudeDriver(session_spec, FakeStore(), sandbox)
    future = asyncio.get_running_loop().create_future()
    driver.pending["tool-1"] = future
    driver.pending_tool_inputs["tool-1"] = ("workspace_bash", {"command": "sleep 5"})
    driver.pending_tool_inputs["tool-1"] = ("workspace_bash", {"command": "sleep 5", NATIVE_ID: "tool-1"})

    class Client:
        async def interrupt(self):
            return None

    driver.client = Client()
    await driver.cancel("run-1")
    assert sandbox.cancelled == [f"{session_spec.native_session_ref or driver.native_session_id}:tool-1"]
    assert future.result().interrupt is True


@pytest.mark.asyncio
async def test_native_backend_defers_pod_and_replays_same_live_driver(session_spec):
    provider = FakeProvider()
    backend = NativeExecutionBackend("postgresql+psycopg://test", provider, driver_factory=FakeDriver)
    session = await backend.ensure_session(session_spec)
    assert provider.ensure_calls == 0
    command = type("Command", (), {"prompt": "hello"})()

    first = [event async for event in backend.start_run(session, command)]
    assert [event.kind for event in first] == ["session_ref", "completed"]
    driver = backend.drivers[session_spec.thread_id]
    resumed = [event async for event in backend.resume_run(session, session.id, [ApprovalDecision("i", "resolved", True)])]
    assert resumed[-1].kind == "completed"
    assert backend.drivers[session_spec.thread_id] is driver
    await backend.cancel_run(session, session.id)
    assert driver.cancelled is True
    await backend.close(session)
    assert driver.closed is True
    assert session_spec.thread_id not in backend.drivers


@pytest.mark.asyncio
async def test_resume_after_driver_loss_is_execution_unknown_not_replayed(session_spec):
    provider = FakeProvider()
    backend = NativeExecutionBackend("postgresql+psycopg://test", provider, driver_factory=FakeDriver)
    session = await backend.ensure_session(session_spec)
    events = [event async for event in backend.resume_run(session, session.id, [])]
    assert events[0].kind == "error"
    assert events[0].payload["code"] == "EXECUTION_UNKNOWN"
    assert backend.drivers == {}
    assert provider.ensure_calls == 0
