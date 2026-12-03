import asyncio
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from claude_agent_sdk import (
    AssistantMessage,
    MirrorErrorMessage,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
    project_key_for_directory,
)

from agui_harness.domain import ApprovalDecision, Engine, EngineEvent
from agui_harness.errors import HarnessError
from agui_harness.execution.native import NativeExecutionBackend
from agui_harness.harness.native_claude import NativeClaudeDriver
from agui_harness.harness.tools import NATIVE_ID


class FakeStore:
    project_key = "project"

    def __init__(self):
        self.project_keys = []
        self.closed = False
        self.committed = []
        self.entries = []

    async def append(self, key, entries):
        self.entries.extend(entries)

    async def wait_for_uuid(self, session_id, entry_uuid, *, timeout=10.0):
        self.committed.append((session_id, entry_uuid))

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

    async def run(self, command):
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
    assert options.include_partial_messages is False
    assert options.plugins == []
    assert options.skills == []
    assert options.env["ANTHROPIC_AUTH_TOKEN"] == session_spec.lease.token
    assert options.env["ANTHROPIC_BASE_URL"] == session_spec.lease.endpoint
    assert Path(options.env["CLAUDE_CONFIG_DIR"]).is_relative_to(Path("/tmp"))
    assert driver.virtual_cwd.as_posix() != session_spec.workspace_path
    assert driver.virtual_cwd.is_relative_to(Path("/tmp"))
    assert store.project_keys == [project_key_for_directory(driver.virtual_cwd)]
    assert options.can_use_tool == driver._can_use_tool

    resumed = replace(session_spec, native_session_ref=str(uuid.uuid4()))
    resumed_driver = NativeClaudeDriver(resumed, store, sandbox)
    assert resumed_driver.options().resume == resumed.native_session_ref


@pytest.mark.asyncio
async def test_native_approval_flushes_transcript_before_emitting(session_spec):
    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())
    order = []
    flush = AsyncMock(side_effect=lambda: order.append("flush"))
    driver.client = SimpleNamespace(
        _query=SimpleNamespace(_transcript_mirror_batcher=SimpleNamespace(flush=flush))
    )
    task = asyncio.create_task(
        driver._can_use_tool(
            "mcp__workspace__workspace_write",
            {"file_path": "marker.txt", "content": "ok"},
            SimpleNamespace(tool_use_id="tool-1"),
        )
    )
    event = await driver.queue.get()
    order.append("approval")
    assert event.kind == "approval_requested"
    assert order == ["flush", "approval"]
    flush.assert_awaited_once()
    driver.resolve(ApprovalDecision("tool-1", "resolved", True))
    assert (await task).behavior == "allow"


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
async def test_native_backend_reads_codex_native_session_reference(session_spec):
    provider = FakeProvider()
    backend = NativeExecutionBackend("postgresql+psycopg://test", provider)
    session = await backend.ensure_session(replace(
        session_spec,
        engine=Engine.CODEX,
    ))
    driver = backend._driver(session)
    driver.native_session_ref = "codex-native-1"

    assert backend.native_session_for(session_spec.thread_id) == "codex-native-1"
    await driver.close()


@pytest.mark.asyncio
async def test_native_backend_defers_pod_and_replays_same_live_driver(session_spec):
    provider = FakeProvider()
    backend = NativeExecutionBackend("postgresql+psycopg://test", provider, driver_factory=FakeDriver)
    session = await backend.ensure_session(session_spec)
    session = replace(session, native_session_ref="native-1")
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
async def test_resume_without_durable_checkpoint_is_execution_unknown(session_spec):
    provider = FakeProvider()
    backend = NativeExecutionBackend("postgresql+psycopg://test", provider, driver_factory=FakeDriver)
    session = await backend.ensure_session(session_spec)
    events = [event async for event in backend.resume_run(session, session.id, [])]
    assert events[0].kind == "error"
    assert events[0].payload["code"] == "EXECUTION_UNKNOWN"
    assert backend.drivers == {}
    assert provider.ensure_calls == 0


@pytest.mark.asyncio
async def test_native_messages_commit_full_content_before_public_events(session_spec):
    store = FakeStore()
    driver = NativeClaudeDriver(session_spec, store, FakeSandbox())
    assistant = AssistantMessage(
        content=[
            TextBlock(text="writing"),
            ToolUseBlock(id="tool-1", name="mcp__workspace__workspace_write", input={"file_path": "a.txt", "content": "ok"}),
        ],
        model="claude-default",
        message_id="msg-1",
        uuid="assistant-1",
        session_id=driver.native_session_id,
    )
    await driver._convert_assistant_message(assistant)
    entry = store.entries[0]
    assert entry["uuid"] == "assistant-1"
    assert [block["type"] for block in entry["message"]["content"]] == ["text", "tool_use"]
    assert entry["message"]["content"][1]["id"] == "tool-1"
    assert (await driver.queue.get()).kind == "text_delta"
    assert (await driver.queue.get()).kind == "tool_call"

    user = UserMessage(
        content=[ToolResultBlock(tool_use_id="tool-1", content="ok", is_error=False)],
        uuid="user-1",
    )
    await driver._convert_user_message(user)
    result_entry = store.entries[1]
    assert result_entry["uuid"] == "user-1"
    assert result_entry["message"]["content"][0]["type"] == "tool_result"
    assert result_entry["message"]["content"][0]["tool_use_id"] == "tool-1"
    assert (await driver.queue.get()).kind == "tool_result"


@pytest.mark.asyncio
async def test_native_messages_wait_for_transcript_commit(session_spec):
    store = FakeStore()
    driver = NativeClaudeDriver(session_spec, store, FakeSandbox())
    flush = AsyncMock()
    driver.client = SimpleNamespace(
        _query=SimpleNamespace(_transcript_mirror_batcher=SimpleNamespace(flush=flush))
    )
    assistant = AssistantMessage(
        content=[TextBlock(text="committed")],
        model="claude-default",
        uuid="assistant-1",
    )
    await driver._convert_assistant_message(assistant)
    assert store.committed == [(driver.native_session_id, "assistant-1")]
    event = await driver.queue.get()
    assert event.payload["text"] == "committed"

    user = UserMessage(
        content=[ToolResultBlock(tool_use_id="tool-1", content="ok", is_error=False)],
        uuid="user-1",
    )
    await driver._convert_user_message(user)
    assert store.committed[-1] == (driver.native_session_id, "user-1")
    result = await driver.queue.get()
    assert result.kind == "tool_result"
    assert result.payload["content"] == "ok"
    assert flush.await_count == 2


@pytest.mark.asyncio
async def test_native_tool_commit_gate_flushes_before_wait(session_spec):
    from agui_harness.harness.native_claude import _NativeCommitGate

    order = []
    flush = AsyncMock(side_effect=lambda: order.append("flush"))

    class Store:
        async def wait_for_tool_use(self, session_id, tool_use_id, *, timeout=10.0):
            order.append(("commit", session_id, tool_use_id))

    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())
    driver.client = SimpleNamespace(
        _query=SimpleNamespace(_transcript_mirror_batcher=SimpleNamespace(flush=flush))
    )
    gate = _NativeCommitGate(driver, Store())
    await gate.wait_for_tool_use("session-1", "tool-1")
    assert order == ["flush", ("commit", "session-1", "tool-1")]


@pytest.mark.asyncio
async def test_native_tool_message_uses_sandbox_commit_gate_without_mirror_wait(session_spec):
    store = FakeStore()
    store.wait_for_uuid = AsyncMock(side_effect=AssertionError("must not wait before the Sandbox commit gate"))
    driver = NativeClaudeDriver(session_spec, store, FakeSandbox())
    message = AssistantMessage(
        content=[ToolUseBlock(id="tool-1", name="mcp__workspace__workspace_write", input={"file_path": "a.txt", "content": "ok"})],
        model="claude-default",
        uuid="assistant-pending",
    )
    await driver._convert_assistant_message(message)
    event = await driver.queue.get()
    assert event.kind == "tool_call"
    assert event.payload["id"] == "tool-1"
    store.wait_for_uuid.assert_not_called()


@pytest.mark.asyncio
async def test_native_tool_commit_gate_reflushes_until_mirror_arrives(session_spec):
    from agui_harness.harness.native_claude import _NativeCommitGate

    class Store:
        calls = 0

        async def wait_for_tool_use(self, session_id, tool_use_id, *, timeout=10.0):
            self.calls += 1
            if self.calls == 1:
                raise HarnessError("EXECUTION_UNKNOWN", "not committed yet", 500)

    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())
    flush = AsyncMock()
    driver.client = SimpleNamespace(
        _query=SimpleNamespace(_transcript_mirror_batcher=SimpleNamespace(flush=flush))
    )
    store = Store()
    gate = _NativeCommitGate(driver, store)
    await gate.wait_for_tool_use("session-1", "tool-1", timeout=0.5)
    assert store.calls == 2
    assert flush.await_count == 2


@pytest.mark.asyncio
async def test_native_commit_failure_closes_sandbox_gate(session_spec):
    from agui_harness.harness.native_claude import _NativeCommitGate

    store = FakeStore()
    store.append = AsyncMock(side_effect=HarnessError("EXECUTION_UNKNOWN", "commit unavailable", 500))
    driver = NativeClaudeDriver(session_spec, store, FakeSandbox())
    message = AssistantMessage(content=[TextBlock(text="uncommitted")], model="claude-default", uuid="assistant-1")
    with pytest.raises(HarnessError, match="commit unavailable"):
        await driver._convert_assistant_message(message)
    gate = _NativeCommitGate(driver, store)
    with pytest.raises(HarnessError, match="commit unavailable"):
        await gate.wait_for_tool_use(driver.native_session_id, "tool-1")


@pytest.mark.asyncio
async def test_native_subagent_messages_do_not_enter_main_transcript(session_spec):
    store = FakeStore()
    driver = NativeClaudeDriver(session_spec, store, FakeSandbox())
    assistant = AssistantMessage(
        content=[TextBlock(text="subagent")],
        model="claude-default",
        uuid="subagent-1",
        parent_tool_use_id="parent-tool",
    )
    await driver._convert_assistant_message(assistant)
    user = UserMessage(content="subagent result", uuid="subagent-2", parent_tool_use_id="parent-tool")
    await driver._convert_user_message(user)
    assert store.entries == []
    assert driver.queue.empty()


@pytest.mark.asyncio
async def test_native_gate_rechecks_mirror_failure_after_flush(session_spec):
    from agui_harness.harness.native_claude import _NativeCommitGate

    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())
    flush = AsyncMock(side_effect=lambda: setattr(driver, "mirror_error", True))
    driver.client = SimpleNamespace(
        _query=SimpleNamespace(_transcript_mirror_batcher=SimpleNamespace(flush=flush))
    )
    gate = _NativeCommitGate(driver, FakeStore())

    async def execute():
        raise AssertionError("Sandbox must not execute")

    with pytest.raises(HarnessError, match="Native transcript commit"):
        await gate.execute_committed(driver.native_session_id, "tool-1", execute)


@pytest.mark.asyncio
async def test_native_gate_rechecks_mirror_failure_after_store_wait(session_spec):
    from agui_harness.harness.native_claude import _NativeCommitGate

    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())

    class Store:
        async def wait_for_tool_use(self, session_id, tool_use_id, *, timeout=10.0):
            driver.mirror_error = True

    gate = _NativeCommitGate(driver, Store())

    async def execute():
        raise AssertionError("Sandbox must not execute")

    with pytest.raises(HarnessError, match="Native transcript commit"):
        await gate.execute_committed(driver.native_session_id, "tool-1", execute)


@pytest.mark.asyncio
async def test_native_mirror_error_is_execution_unknown(session_spec):
    driver = NativeClaudeDriver(session_spec, FakeStore(), FakeSandbox())

    class Client:
        async def receive_response(self):
            yield MirrorErrorMessage(subtype="mirror_error", data={})

    driver.client = Client()
    await driver._process_stream()
    event = await driver.queue.get()
    assert event.kind == "error"
    assert event.payload["code"] == "EXECUTION_UNKNOWN"
    assert driver.mirror_error is True
    assert await driver.queue.get() is None
