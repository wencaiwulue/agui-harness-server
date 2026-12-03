import uuid
from pathlib import Path

import pytest

from agui_harness.harness.claude import build_claude_options
from agui_harness.harness.tools import (
    build_workspace_tools,
    create_workspace_server,
    inject_native_tool_use_id,
)


class FakeSandbox:
    def __init__(self):
        self.calls = []

    async def execute(self, tool, input, idempotency_key):
        self.calls.append((tool, input, idempotency_key))
        return {"content": [{"type": "text", "text": "sandbox-ok"}]}


@pytest.mark.asyncio
async def test_remote_tool_strips_internal_id_and_uses_stable_idempotency_key():
    sandbox = FakeSandbox()
    tools = {item.name: item for item in build_workspace_tools(sandbox, "session-1")}
    result = await tools["workspace_read"].handler({
        "file_path": "README.md",
        "_native_tool_use_id": "native-call-7",
    })
    assert result["content"][0]["text"] == "sandbox-ok"
    assert sandbox.calls == [(
        "read",
        {"file_path": "README.md"},
        "session-1:native-call-7",
    )]


@pytest.mark.asyncio
async def test_remote_tool_waits_for_native_commit_before_sandbox():
    order = []

    class Gate:
        async def wait_for_tool_use(self, session_id, tool_use_id, *, timeout=10.0):
            order.append(("commit", session_id, tool_use_id))

    sandbox = FakeSandbox()

    async def execute(tool, input, idempotency_key):
        order.append(("sandbox", idempotency_key))
        return {"content": [], "is_error": False}

    sandbox.execute = execute
    tools = {item.name: item for item in build_workspace_tools(sandbox, "session-1", commit_gate=Gate())}
    await tools["workspace_read"].handler({"file_path": "a.txt", "_native_tool_use_id": "call-1"})
    assert order == [
        ("commit", "session-1", "call-1"),
        ("sandbox", "session-1:call-1"),
    ]


@pytest.mark.asyncio
async def test_remote_tool_rejects_missing_native_id():
    sandbox = FakeSandbox()
    tools = {item.name: item for item in build_workspace_tools(sandbox, "session-1")}
    with pytest.raises(ValueError, match="native tool_use_id"):
        await tools["workspace_bash"].handler({"command": "pwd"})
    assert sandbox.calls == []


@pytest.mark.asyncio
async def test_pre_tool_hook_overwrites_forged_id_without_changing_permission_decision():
    result = await inject_native_tool_use_id(
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__workspace__workspace_bash",
            "tool_input": {"command": "pwd", "_native_tool_use_id": "forged"},
        },
        "native-real-id",
        {},
    )
    output = result["hookSpecificOutput"]
    assert output["hookEventName"] == "PreToolUse"
    assert output["updatedInput"] == {
        "command": "pwd",
        "_native_tool_use_id": "native-real-id",
    }
    assert "permissionDecision" not in output


def test_claude_options_disable_local_tools_and_enable_external_native_sessions():
    sandbox = FakeSandbox()
    session_id = str(uuid.uuid4())
    store = object()
    options = build_claude_options(
        session_store=store,
        sandbox=sandbox,
        session_id=session_id,
        model="claude-default",
        cwd=Path("/tmp/harness"),
        env={"ANTHROPIC_AUTH_TOKEN": "test-only"},
        can_use_tool=None,
        resume=False,
    )
    assert options.tools == []
    assert options.session_store is store
    assert options.session_store_flush == "eager"
    assert options.session_id == session_id
    assert options.resume is None
    assert options.mcp_servers["workspace"]["type"] == "sdk"
    assert options.permission_mode == "default"
    assert options.hooks["PreToolUse"][0].on_failure == "block"
    assert options.hooks["PreToolUse"][0].hooks == [inject_native_tool_use_id]

    resumed = build_claude_options(
        session_store=store,
        sandbox=sandbox,
        session_id=session_id,
        model="claude-default",
        cwd=Path("/tmp/harness"),
        env={},
        can_use_tool=None,
        resume=True,
    )
    assert resumed.session_id is None
    assert resumed.resume == session_id


def test_workspace_server_has_exact_fixed_tool_family():
    server = create_workspace_server(FakeSandbox(), "session-1")
    assert server["name"] == "workspace"
    assert server["type"] == "sdk"
    names = {item.name for item in build_workspace_tools(FakeSandbox(), "session-1")}
    assert names == {
        "workspace_read",
        "workspace_write",
        "workspace_edit",
        "workspace_bash",
        "workspace_glob",
        "workspace_grep",
    }
