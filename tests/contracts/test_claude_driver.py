import pytest
import asyncio
from agui_harness.domain import EngineEvent, StartRunCommand, ApprovalDecision


def start_command():
    return StartRunCommand("r1", "test prompt")


def allow(approval_event):
    return ApprovalDecision(
        interrupt_id=approval_event.payload["interrupt_id"],
        status="resolved",
        approved=True,
    )


@pytest.mark.asyncio
async def test_permission_callback_pauses_and_resumes(claude_driver, fake_claude_client):
    # First verify the options are built correctly
    opts = claude_driver.options()
    assert opts.setting_sources == []
    assert opts.strict_mcp_config is True

    # Test the _can_use_tool callback directly
    class MockContext:
        tool_use_id = "tool-use-1"

    # Start the permission callback in a task since it will wait
    permission_task = asyncio.create_task(
        claude_driver._can_use_tool("test_tool", {"arg": "value"}, MockContext())
    )

    # Wait for the approval event to be queued
    approval_event = await asyncio.wait_for(claude_driver.queue.get(), timeout=1.0)

    # Verify the approval event
    assert approval_event.kind == "approval_requested"
    assert approval_event.payload["engine_ref"] == "tool-use-1"

    # Now resolve the approval
    decision = allow(approval_event)
    claude_driver.resolve(decision)

    # Wait for the permission result
    result = await asyncio.wait_for(permission_task, timeout=1.0)

    # Check the permission result
    assert result.behavior == "allow"


@pytest.mark.asyncio
async def test_options_construction(claude_driver, session_spec):
    # Test that options are built correctly from the spec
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
