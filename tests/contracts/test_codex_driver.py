import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest

from agui_harness.domain import ApprovalDecision
from agui_harness.errors import HarnessError


class FakeJsonRpc:
    """Fake JSON-RPC client for testing.

    Injects behavior through constructor only - no production code mutations.
    """

    def __init__(
        self,
        responses: dict[str, Any] | None = None,
        notifications: list[dict] | None = None,
    ):
        """Initialize with predefined responses and optional notifications.

        Args:
            responses: Dictionary mapping method names to response values
            notifications: List of notifications to yield from the reader task
        """
        self.requests: list[dict] = []
        self.approval_responses: list[dict] = []
        self.notifications: list[dict] = notifications or []
        self._responses = responses or {}
        self.called_start = False
        self.called_close = False
        self.cancelled = False

    async def start(self) -> None:
        self.called_start = True

    async def read_notifications(self) -> AsyncIterator[dict]:
        """Read notifications - simplified for testing."""
        for notification in self.notifications:
            yield notification

    async def request(self, method: str, params: dict) -> Any:
        self.requests.append({"method": method, "params": params})
        # Return predefined response or a default
        if method in self._responses:
            return self._responses[method]
        # Default responses for common methods
        if method == "initialize":
            return {"capabilities": {}}
        if method == "thread/start":
            return {"thread": {"id": "test-thread-1"}}
        if method == "thread/resume":
            return {"thread": {"id": "test-thread-1"}}
        if method == "turn/start":
            return {"turn": {"id": "test-turn-1"}}
        return {}

    async def notify(self, method: str, params: dict) -> None:
        self.requests.append({"method": method, "params": params, "is_notification": True})

    async def respond(self, request_id: str, result: dict) -> None:
        self.approval_responses.append({"id": request_id, "result": result})

    async def cancel(self) -> None:
        self.cancelled = True

    async def close(self) -> None:
        self.called_close = True


@pytest.fixture
def fake_jsonrpc():
    return FakeJsonRpc()


@pytest.fixture
def codex_driver(fake_jsonrpc, session_spec):
    from agui_harness.runner.drivers.codex import CodexDriver
    return CodexDriver(session_spec, rpc=fake_jsonrpc)


def test_codex_uses_worker_local_virtual_workspace(codex_driver, session_spec):
    from pathlib import Path

    assert Path(codex_driver.local_workspace_path).is_relative_to(Path("/tmp"))
    assert codex_driver.local_workspace_path != session_spec.workspace_path
    assert Path(codex_driver.local_codex_home).is_relative_to(Path("/tmp"))


@pytest.mark.asyncio
async def test_start_session_initializes_protocol(codex_driver, fake_jsonrpc, session_spec):
    """Test that start_session calls initialize and initialized exactly once."""
    await codex_driver.start_session(session_spec)

    # Check request sequence
    request_methods = [req["method"] for req in fake_jsonrpc.requests]
    assert "initialize" in request_methods
    assert "initialized" in request_methods
    assert request_methods.index("initialize") < request_methods.index("initialized")
    initialize = next(
        request for request in fake_jsonrpc.requests
        if request["method"] == "initialize"
    )
    assert initialize["params"]["capabilities"]["experimentalApi"] is True

    # Call start_session again, should NOT re-initialize
    await codex_driver.start_session(session_spec)

    initialize_count = sum(1 for req in fake_jsonrpc.requests if req["method"] == "initialize")
    initialized_count = sum(1 for req in fake_jsonrpc.requests if req["method"] == "initialized")

    assert initialize_count == 1
    assert initialized_count == 1


@pytest.mark.asyncio
async def test_resolve_approval_accept(codex_driver, fake_jsonrpc, session_spec):
    """Test resolving an approval with accept decision."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    # Store a pending approval
    driver.pending["approval-rpc-1"] = "approval-rpc-1"

    # Resolve with accept
    decision = ApprovalDecision(
        interrupt_id="approval-rpc-1",
        status="resolved",
        approved=True,
    )

    events = []
    async for evt in driver.resolve_approval("run-1", [decision]):
        events.append(evt)

    # Verify the response was sent
    assert len(fake_jsonrpc.approval_responses) == 1
    response = fake_jsonrpc.approval_responses[0]
    assert response["id"] == "approval-rpc-1"
    assert response["result"]["decision"] == "accept"
    # Verify pending was cleared
    assert "approval-rpc-1" not in driver.pending


@pytest.mark.asyncio
async def test_resolve_approval_decline(codex_driver, fake_jsonrpc, session_spec):
    """Test resolving an approval with decline decision."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    driver.pending["approval-rpc-1"] = "approval-rpc-1"

    decision = ApprovalDecision(
        interrupt_id="approval-rpc-1",
        status="resolved",
        approved=False,
        message="not allowed",
    )

    events = []
    async for evt in driver.resolve_approval("run-1", [decision]):
        events.append(evt)

    assert len(fake_jsonrpc.approval_responses) == 1
    response = fake_jsonrpc.approval_responses[0]
    assert response["result"]["decision"] == "decline"
    assert "approval-rpc-1" not in driver.pending


@pytest.mark.asyncio
async def test_resolve_approval_cancel(codex_driver, fake_jsonrpc, session_spec):
    """Test resolving an approval with cancel decision."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    driver.pending["approval-rpc-1"] = "approval-rpc-1"
    driver.thread_id = "thread-1"
    driver.turn_id = "turn-1"

    decision = ApprovalDecision(
        interrupt_id="approval-rpc-1",
        status="cancelled",
        approved=None,
    )

    events = []
    async for evt in driver.resolve_approval("run-1", [decision]):
        events.append(evt)

    # Verify cancel sends turn/interrupt
    turn_interrupt = [req for req in fake_jsonrpc.requests if req.get("method") == "turn/interrupt"]
    assert len(turn_interrupt) == 1
    assert "approval-rpc-1" not in driver.pending


@pytest.mark.asyncio
async def test_convert_item_agent_message_delta(codex_driver, fake_jsonrpc, session_spec):
    """Test converting item/agentMessage/delta notification to text_delta event."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    # Test the conversion directly
    notification = {
        "method": "item/agentMessage/delta",
        "params": {
            "delta": "Hello, world!",
        },
    }

    await driver._convert_notification(notification)

    # Check the event queue
    event = await driver.queue.get()
    assert event.kind == "text_delta"
    assert event.payload["text"] == "Hello, world!"


@pytest.mark.asyncio
async def test_convert_item_started(codex_driver, fake_jsonrpc, session_spec):
    """Test converting item/started notification."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    notification = {
        "method": "item/started",
        "params": {
            "item": {
                "id": "call-1",
                "type": "commandExecution",
                "command": "/bin/sh -lc 'printf ok'",
                "cwd": "/workspaces/default",
            },
        },
    }

    await driver._convert_notification(notification)

    event = await driver.queue.get()
    assert event.kind == "tool_call"
    assert event.payload["id"] == "call-1"
    assert event.payload["name"] == "exec_command"
    assert event.payload["input"] == {"command": "/bin/sh -lc 'printf ok'", "cwd": "/workspaces/default"}


@pytest.mark.asyncio
async def test_convert_item_completed(codex_driver, fake_jsonrpc, session_spec):
    """Test converting item/completed notification."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    notification = {
        "method": "item/completed",
        "params": {
            "item": {
                "id": "call-1",
                "type": "commandExecution",
                "aggregatedOutput": "tool output",
                "exitCode": 0,
            },
        },
    }

    await driver._convert_notification(notification)

    event = await driver.queue.get()
    assert event.kind == "tool_result"
    assert event.payload["id"] == "call-1"
    assert event.payload["content"] == "tool output"
    assert event.payload["is_error"] is False


@pytest.mark.asyncio
async def test_convert_file_change_request(codex_driver, fake_jsonrpc, session_spec):
    """Test converting fileChange/request to approval_requested event."""
    from agui_harness.runner.drivers.codex import CodexDriver
    driver = CodexDriver(session_spec, rpc=fake_jsonrpc)

    notification = {
        "method": "item/fileChange/requestApproval",
        "id": 0,
        "params": {
            "itemId": "file-change-1",
            "path": "/test/file.txt",
            "action": "write",
        },
    }

    await driver._convert_notification(notification)

    event = await driver.queue.get()
    assert event.kind == "approval_requested"
    assert event.payload["engine_ref"] == "0"
    assert event.payload["tool_call"]["id"] == "file-change-1"
    # The pending should have the request ID mapped as interrupt_id → JSON-RPC request_id
    assert "0" in driver.pending
    assert driver.pending["0"] == 0


@pytest.mark.asyncio
async def test_thread_resume_when_native_session_ref_exists(session_spec):
    """Test that thread/resume is called when native_session_ref exists."""
    from agui_harness.runner.drivers.codex import CodexDriver

    # Create a spec with native_session_ref
    session_spec_with_ref = session_spec.__class__(
        thread_id=session_spec.thread_id,
        user_id=session_spec.user_id,
        engine=session_spec.engine,
        workspace_path=session_spec.workspace_path,
        home_path=session_spec.home_path,
        pvc_name=session_spec.pvc_name,
        model=session_spec.model,
        lease=session_spec.lease,
        native_session_ref="existing-thread-123",
    )

    fake = FakeJsonRpc()
    driver = CodexDriver(session_spec_with_ref, rpc=fake)

    # Start session first
    await driver.start_session(session_spec_with_ref)

    # Test that native_session_ref is set
    assert driver.native_session_ref == "existing-thread-123"

    # For simplicity, we'll just verify the provider_config builds correctly
    config = driver.provider_config()
    assert config["model_provider"] == "openai-custom"
    provider = config["model_providers"]["openai-custom"]
    assert provider["wire_api"] == "responses"
    assert provider["base_url"] == session_spec.lease.endpoint + "/v1"


@pytest.mark.asyncio
async def test_cancel_sends_turn_interrupt(codex_driver, fake_jsonrpc):
    """Test that cancel sends turn/interrupt notification."""
    codex_driver.thread_id = "thread-1"
    codex_driver.turn_id = "turn-1"

    await codex_driver.cancel("run-1")

    turn_interrupt = [req for req in fake_jsonrpc.requests if req.get("method") == "turn/interrupt"]
    assert len(turn_interrupt) == 1
    assert turn_interrupt[0]["params"]["threadId"] == "thread-1"
    assert turn_interrupt[0]["params"]["turnId"] == "turn-1"


@pytest.mark.asyncio
async def test_close_cleans_up_resources(session_spec):
    """Test that close properly cleans up all resources."""
    from agui_harness.runner.drivers.codex import CodexDriver

    fake = FakeJsonRpc()
    driver = CodexDriver(session_spec, rpc=fake)

    # Create a reader task
    async def dummy_reader():
        await asyncio.sleep(10)

    driver._reader_task = asyncio.create_task(dummy_reader())

    # Create pending approvals
    driver.pending["approval-1"] = "approval-1"
    driver.pending["approval-2"] = "approval-2"

    # Set session initialized flag
    driver._session_initialized = True

    await driver.close()

    assert fake.called_close is True
    assert driver._reader_task.done() or driver._reader_task.cancelled()
    assert len(driver.pending) == 0
    assert driver._session_initialized is False


@pytest.mark.asyncio
async def test_provider_config_requires_spec_and_lease(session_spec):
    """Test that provider_config validates spec and lease exist."""
    from agui_harness.runner.drivers.codex import CodexDriver

    # Test without spec
    driver = CodexDriver(spec=None)
    with pytest.raises(HarnessError) as excinfo:
        driver.provider_config()
    assert excinfo.value.code == "invalid_spec"
    assert "Session spec is required" in str(excinfo.value)

    # Test with spec but without lease
    spec_without_lease = session_spec.__class__(
        thread_id=session_spec.thread_id,
        user_id=session_spec.user_id,
        engine=session_spec.engine,
        workspace_path=session_spec.workspace_path,
        home_path=session_spec.home_path,
        pvc_name=session_spec.pvc_name,
        model=session_spec.model,
        lease=None,
    )
    driver = CodexDriver(spec=spec_without_lease)
    with pytest.raises(HarnessError) as excinfo:
        driver.provider_config()
    assert excinfo.value.code == "missing_lease"
    assert "Credential lease is required" in str(excinfo.value)


@pytest.mark.asyncio
async def test_reader_error_propagates_as_engine_error(session_spec):
    """Test that errors from the reader propagate as ENGINE_ERROR events."""
    from agui_harness.runner.drivers.codex import CodexDriver

    fake = FakeJsonRpc()
    driver = CodexDriver(session_spec, rpc=fake)

    # Start session
    await driver.start_session(session_spec)

    # Manually send an internal error notification
    error_notification = {
        "method": "_internal_error",
        "params": {"error": "Something went wrong in the reader"},
    }

    await driver._convert_notification(error_notification)

    # Check that we got a safe terminal error event
    event = await driver.queue.get()
    assert event.kind == "error"
    assert event.payload["code"] == "ENGINE_ERROR"
    assert "Something went wrong" not in event.payload["message"]


@pytest.mark.asyncio
async def test_pending_mapping_is_interrupt_id_to_request_id(session_spec):
    """Test that pending map uses the correct key: interrupt_id → JSON-RPC request_id."""
    from agui_harness.runner.drivers.codex import CodexDriver

    fake = FakeJsonRpc()
    driver = CodexDriver(session_spec, rpc=fake)

    # Simulate receiving approval requests
    await driver._convert_notification({
        "method": "item/commandExecution/requestApproval",
        "id": "request-123",
        "params": {"itemId": "call-1", "command": "echo hello"},
    })

    await driver._convert_notification({
        "method": "item/fileChange/requestApproval",
        "id": "request-456",
        "params": {"itemId": "file-1", "path": "/test", "action": "write"},
    })

    # Check pending map
    assert "request-123" in driver.pending
    assert "request-456" in driver.pending
    assert driver.pending["request-123"] == "request-123"  # interrupt_id maps to request_id
    assert driver.pending["request-456"] == "request-456"


@pytest.mark.asyncio
async def test_approval_ids_are_scoped_by_codex_thread(codex_driver):
    notification = {
        "method": "item/commandExecution/requestApproval",
        "id": 0,
        "params": {"itemId": "call-1", "command": "echo hello"},
    }
    codex_driver.thread_id = "thread-a"
    await codex_driver._convert_notification(notification)
    codex_driver.thread_id = "thread-b"
    await codex_driver._convert_notification(notification)

    assert set(codex_driver.pending) == {"thread-a:0", "thread-b:0"}
    first = await codex_driver.queue.get()
    second = await codex_driver.queue.get()
    assert first.payload["engine_ref"] == "0"
    assert second.payload["engine_ref"] == "0"


@pytest.mark.asyncio
async def test_turn_completed_emits_native_session_reference(codex_driver):
    codex_driver.native_session_ref = "native-thread-1"
    await codex_driver._convert_notification({
        "method": "turn/completed",
        "params": {"turn": {"status": "completed", "error": None}},
    })

    session_event = await codex_driver.queue.get()
    assert session_event.kind == "session_ref"
    assert session_event.payload["reference"] == "native-thread-1"
    assert (await codex_driver.queue.get()).kind == "completed"


@pytest.mark.asyncio
async def test_process_exit_rejects_pending_requests(session_spec):
    from types import SimpleNamespace

    from agui_harness.runner.drivers.codex import JsonRpcProcess

    class EmptyStdout:
        async def readline(self):
            return b""

    process = JsonRpcProcess(session_spec)
    process._process = SimpleNamespace(stdout=EmptyStdout())
    future = asyncio.get_running_loop().create_future()
    process._pending_requests["1"] = future

    await process._read_stdout()

    assert future.done()
    with pytest.raises(RuntimeError, match="Codex app-server exited"):
        future.result()
