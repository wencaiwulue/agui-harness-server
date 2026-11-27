import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from claude_agent_sdk.types import (
    AssistantMessage,
    PermissionResultAllow,
    PermissionResultDeny,
    ResultMessage,
    StreamEvent,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

from agui_harness.domain import ApprovalDecision, StartRunCommand


class FakeClaudeClient:
    """Fake Claude SDK client for testing.

    Injects behavior through constructor only - no production code mutations.
    """

    def __init__(
        self,
        messages: list[Any] | None = None,
        can_use_tool: Any | None = None,
    ):
        """Initialize with predefined messages and optional permission callback.

        Args:
            messages: List of SDK messages to yield from receive_response
            can_use_tool: Optional permission callback to use
        """
        self._test_messages = messages or []
        self._test_can_use_tool = can_use_tool
        self.permission_results = []
        self.called_connect = False
        self.called_disconnect = False
        self.called_interrupt = False
        self.query_prompt: str | None = None

    async def connect(self) -> None:
        self.called_connect = True

    async def query(self, prompt: str) -> None:
        self.query_prompt = prompt

    async def receive_response(self) -> AsyncIterator[Any]:
        # If we have a permission callback, simulate that first
        if self._test_can_use_tool:
            # Create a mock context
            class MockContext:
                tool_use_id = "tool-use-1"

            result = await self._test_can_use_tool("test_tool", {"arg": "value"}, MockContext())
            self.permission_results.append(result)

        # Yield all predefined messages
        for msg in self._test_messages:
            yield msg

    async def interrupt(self) -> None:
        self.called_interrupt = True

    async def disconnect(self) -> None:
        self.called_disconnect = True


@pytest.fixture
def fake_claude_client():
    return FakeClaudeClient()


@pytest.fixture
def claude_driver(session_spec):
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver
    return ClaudeCodeDriver(session_spec)


def test_options_construction(claude_driver, session_spec):
    """Test that options are built correctly from the session spec."""
    opts = claude_driver.options()

    assert opts.cwd == session_spec.workspace_path
    assert opts.resume == session_spec.native_session_ref
    assert opts.model == session_spec.model
    assert opts.permission_mode == "default"
    assert opts.allowed_tools == []
    assert opts.setting_sources == []
    assert opts.skills == []
    assert opts.strict_mcp_config is True
    assert opts.mcp_servers == {}
    assert opts.plugins == []
    assert opts.include_partial_messages is True
    assert opts.env["ANTHROPIC_BASE_URL"] == session_spec.lease.endpoint
    assert opts.env["ANTHROPIC_API_KEY"] == session_spec.lease.token


@pytest.mark.asyncio
async def test_permission_callback_pauses_and_resumes(session_spec):
    """Test that permission callback pauses and resumes correctly."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Test the _can_use_tool callback directly
    class MockContext:
        tool_use_id = "tool-use-1"

    # Start the permission callback in a task since it will wait
    permission_task = asyncio.create_task(
        driver._can_use_tool("test_tool", {"arg": "value"}, MockContext())
    )

    # Wait for the approval event to be queued
    approval_event = await asyncio.wait_for(driver.queue.get(), timeout=1.0)

    # Verify the approval event
    assert approval_event.kind == "approval_requested"
    assert approval_event.payload["engine_ref"] == "tool-use-1"

    # Now resolve the approval
    decision = ApprovalDecision(
        interrupt_id="tool-use-1",
        status="resolved",
        approved=True,
    )
    driver.resolve(decision)

    # Wait for the permission result
    result = await asyncio.wait_for(permission_task, timeout=1.0)

    # Check the permission result
    assert isinstance(result, PermissionResultAllow)
    assert result.behavior == "allow"


@pytest.mark.asyncio
async def test_ask_user_question_allow_includes_selected_answer(session_spec):
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    class MockContext:
        tool_use_id = "question-1"

    tool_input = {
        "questions": [{
            "question": "May I write the file?",
            "header": "Approval",
            "multiSelect": False,
            "options": [
                {"label": "Approve", "description": "Write the file"},
                {"label": "Cancel", "description": "Do not write"},
            ],
        }]
    }
    permission_task = asyncio.create_task(
        driver._can_use_tool("AskUserQuestion", tool_input, MockContext())
    )
    await asyncio.wait_for(driver.queue.get(), timeout=1.0)
    driver.resolve(ApprovalDecision("question-1", "resolved", approved=True))

    result = await asyncio.wait_for(permission_task, timeout=1.0)
    assert isinstance(result, PermissionResultAllow)
    assert result.updated_input == {**tool_input, "answers": {"May I write the file?": "Approve"}}


@pytest.mark.asyncio
async def test_permission_deny(session_spec):
    """Test permission denial."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    class MockContext:
        tool_use_id = "tool-use-1"

    permission_task = asyncio.create_task(
        driver._can_use_tool("test_tool", {"arg": "value"}, MockContext())
    )

    # Wait for approval event
    await asyncio.wait_for(driver.queue.get(), timeout=1.0)

    # Deny the approval
    decision = ApprovalDecision(
        interrupt_id="tool-use-1",
        status="resolved",
        approved=False,
        message="denied by user",
    )
    driver.resolve(decision)

    result = await asyncio.wait_for(permission_task, timeout=1.0)
    assert isinstance(result, PermissionResultDeny)
    assert result.behavior == "deny"
    assert result.message == "denied by user"
    assert result.interrupt is False


@pytest.mark.asyncio
async def test_permission_cancel(session_spec):
    """Test permission cancellation."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    class MockContext:
        tool_use_id = "tool-use-1"

    permission_task = asyncio.create_task(
        driver._can_use_tool("test_tool", {"arg": "value"}, MockContext())
    )

    # Wait for approval event
    await asyncio.wait_for(driver.queue.get(), timeout=1.0)

    # Cancel the approval
    decision = ApprovalDecision(
        interrupt_id="tool-use-1",
        status="cancelled",
        approved=None,
    )
    driver.resolve(decision)

    result = await asyncio.wait_for(permission_task, timeout=1.0)
    assert isinstance(result, PermissionResultDeny)
    assert result.behavior == "deny"
    assert result.message == "cancelled"
    assert result.interrupt is True


@pytest.mark.asyncio
async def test_invalid_approval_id_preserves_pending(session_spec):
    """Test that invalid approval IDs don't remove pending futures."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create a pending future
    future = asyncio.Future()
    driver.pending["valid-id"] = future

    # Try to resolve an invalid ID - but actually let's skip since _resolve_single_decision
    # would raise. Instead test the public API resolve_approval which handles it.
    decision = ApprovalDecision(
        interrupt_id="invalid-id",
        status="resolved",
        approved=True,
    )

    # Test with resolve_approval which handles KeyError
    events = []
    async for evt in driver.resolve_approval("run-1", [decision]):
        events.append(evt)

    # The valid future should still exist
    assert "valid-id" in driver.pending
    assert not future.done()


@pytest.mark.asyncio
async def test_convert_stream_event_text_delta(session_spec):
    """Test converting StreamEvent with text delta."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create a StreamEvent with text delta
    stream_event = StreamEvent(
        uuid="test-uuid",
        session_id="test-session-id",
        event={
            "type": "content_block_delta",
            "delta": {
                "type": "text_delta",
                "text": "Hello, world!",
            },
        },
    )

    await driver._convert_stream_event(stream_event)

    # Check that session_id was stored
    assert driver._native_session_ref == "test-session-id"

    # Check that text delta event was queued
    event = await driver.queue.get()
    assert event.kind == "text_delta"
    assert event.payload["text"] == "Hello, world!"


@pytest.mark.asyncio
async def test_convert_assistant_message_tool_use(session_spec):
    """Test converting AssistantMessage with ToolUseBlock."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create an AssistantMessage with ToolUseBlock
    assistant_msg = AssistantMessage(
        content=[
            ToolUseBlock(
                id="tool-123",
                name="test_tool",
                input={"key": "value"},
            )
        ],
        model="claude-3-sonnet",
        session_id="test-session-id",
    )

    await driver._convert_assistant_message(assistant_msg)

    # Check that session_id was stored
    assert driver._native_session_ref == "test-session-id"

    # Check that tool_call event was queued
    event = await driver.queue.get()
    assert event.kind == "tool_call"
    assert event.payload["id"] == "tool-123"
    assert event.payload["name"] == "test_tool"
    assert event.payload["input"] == {"key": "value"}


@pytest.mark.asyncio
async def test_convert_assistant_message_text(session_spec):
    """Test converting AssistantMessage with TextBlock."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create an AssistantMessage with TextBlock
    assistant_msg = AssistantMessage(
        content=[
            TextBlock(text="Hello from the model!")
        ],
        model="claude-3-sonnet",
    )

    await driver._convert_assistant_message(assistant_msg)

    # Check that text delta event was queued
    event = await driver.queue.get()
    assert event.kind == "text_delta"
    assert event.payload["text"] == "Hello from the model!"


@pytest.mark.asyncio
async def test_convert_user_message_tool_result(session_spec):
    """Test converting UserMessage with ToolResultBlock."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create a UserMessage with ToolResultBlock
    user_msg = UserMessage(
        content=[
            ToolResultBlock(
                tool_use_id="tool-123",
                content="Tool executed successfully",
                is_error=False,
            )
        ],
    )

    await driver._convert_user_message(user_msg)

    # Check that tool_result event was queued
    event = await driver.queue.get()
    assert event.kind == "tool_result"
    assert event.payload["id"] == "tool-123"
    assert event.payload["content"] == "Tool executed successfully"
    assert event.payload["is_error"] is False


@pytest.mark.asyncio
async def test_convert_user_message_tool_result_json(session_spec):
    """Test converting UserMessage with ToolResultBlock with list content."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create a UserMessage with ToolResultBlock with list content
    user_msg = UserMessage(
        content=[
            ToolResultBlock(
                tool_use_id="tool-123",
                content=[{"type": "text", "text": "result"}],
                is_error=False,
            )
        ],
    )

    await driver._convert_user_message(user_msg)

    # Check that tool_result event was queued with JSON string
    event = await driver.queue.get()
    assert event.kind == "tool_result"
    assert event.payload["id"] == "tool-123"
    assert isinstance(event.payload["content"], str)  # Should be JSON string


@pytest.mark.asyncio
async def test_convert_result_message_success(session_spec):
    """Test converting successful ResultMessage."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create a successful ResultMessage
    result_msg = ResultMessage(
        subtype="turn",
        duration_ms=1000,
        duration_api_ms=800,
        is_error=False,
        num_turns=1,
        session_id="test-session-id",
    )

    await driver._convert_result_message(result_msg)

    # Check that session_id was stored
    assert driver._native_session_ref == "test-session-id"

    # Check events
    session_event = await driver.queue.get()
    assert session_event.kind == "session_ref"
    assert session_event.payload["reference"] == "test-session-id"

    completed_event = await driver.queue.get()
    assert completed_event.kind == "completed"


@pytest.mark.asyncio
async def test_convert_result_message_error(session_spec):
    """Test converting error ResultMessage."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    driver = ClaudeCodeDriver(session_spec)

    # Create an error ResultMessage
    result_msg = ResultMessage(
        subtype="turn",
        duration_ms=500,
        duration_api_ms=300,
        is_error=True,
        num_turns=1,
        session_id="test-session-id",
        result="Something went wrong",
    )

    await driver._convert_result_message(result_msg)

    # Check events
    session_event = await driver.queue.get()
    assert session_event.kind == "session_ref"

    error_event = await driver.queue.get()
    assert error_event.kind == "error"
    assert error_event.payload["code"] == "ENGINE_ERROR"
    assert "Something went wrong" not in error_event.payload["message"]


@pytest.mark.asyncio
async def test_start_turn_integration(session_spec):
    """Test integration of start_turn with fake client."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    # Create test messages
    test_messages = [
        StreamEvent(
            uuid="uuid-1",
            session_id="session-1",
            event={
                "type": "content_block_delta",
                "delta": {"type": "text_delta", "text": "Hello"},
            },
        ),
        ResultMessage(
            subtype="turn",
            duration_ms=1000,
            duration_api_ms=800,
            is_error=False,
            num_turns=1,
            session_id="session-1",
        ),
    ]

    # Create fake client with test messages
    fake_client = FakeClaudeClient(messages=test_messages)
    driver = ClaudeCodeDriver(session_spec, client=fake_client)

    # Collect events from start_turn
    events = []
    async for event in driver.start_turn(StartRunCommand("run-1", "test prompt")):
        events.append(event)

    # Verify
    assert fake_client.query_prompt == "test prompt"

    # Check that we got the events
    assert len(events) == 3  # text_delta + session_ref + completed
    assert any(e.kind == "text_delta" for e in events)
    assert any(e.kind == "session_ref" for e in events)
    assert any(e.kind == "completed" for e in events)


@pytest.mark.asyncio
async def test_stream_exception_emits_safe_terminal_error(session_spec):
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    class FailingClient(FakeClaudeClient):
        async def receive_response(self):
            raise RuntimeError("sensitive SDK detail")
            yield

    driver = ClaudeCodeDriver(session_spec, client=FailingClient())
    events = [event async for event in driver.start_turn(StartRunCommand("run-1", "test"))]

    assert len(events) == 1
    assert events[0].kind == "error"
    assert events[0].payload["code"] == "ENGINE_ERROR"
    assert "RuntimeError" in events[0].payload["message"]
    assert "sensitive SDK detail" not in events[0].payload["message"]


@pytest.mark.asyncio
async def test_cancel_denies_pending_permissions(session_spec):
    """Test that cancel denies all pending permissions."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    fake_client = FakeClaudeClient()
    driver = ClaudeCodeDriver(session_spec, client=fake_client)

    # Create some pending futures
    future1 = asyncio.Future()
    future2 = asyncio.Future()
    driver.pending["tool-1"] = future1
    driver.pending["tool-2"] = future2

    await driver.cancel("run-1")

    assert fake_client.called_interrupt is True
    assert future1.done()
    assert future2.done()
    assert isinstance(future1.result(), PermissionResultDeny)
    assert isinstance(future2.result(), PermissionResultDeny)


@pytest.mark.asyncio
async def test_close_cleans_up_resources(session_spec):
    """Test that close cleans up all resources properly."""
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    fake_client = FakeClaudeClient()
    driver = ClaudeCodeDriver(session_spec, client=fake_client)

    # Create a stream task
    async def dummy_stream():
        await asyncio.sleep(10)

    driver._stream_task = asyncio.create_task(dummy_stream())

    # Create a pending future
    future = asyncio.Future()
    driver.pending["tool-1"] = future

    await driver.close()

    assert fake_client.called_disconnect is True
    assert driver._stream_task.done() or driver._stream_task.cancelled()
    assert future.done()
    assert isinstance(future.result(), PermissionResultDeny)
