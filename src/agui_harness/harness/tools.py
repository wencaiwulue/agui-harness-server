from typing import Any

from claude_agent_sdk import SdkMcpTool, ToolAnnotations, create_sdk_mcp_server, tool
from claude_agent_sdk.types import McpSdkServerConfig

from agui_harness.harness.ports import Sandbox, SessionCommitGate

NATIVE_ID = "_native_tool_use_id"


def _schema(properties: dict[str, Any], required: list[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            **properties,
            NATIVE_ID: {
                "type": "string",
                "description": "Server-injected native call identifier; never supply this field",
            },
        },
        "required": required,
        "additionalProperties": False,
    }


READ_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "offset": {"type": "integer", "minimum": 0},
    "limit": {"type": "integer", "minimum": 1},
}, ["file_path"])
WRITE_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "content": {"type": "string"},
}, ["file_path", "content"])
EDIT_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "old_string": {"type": "string"},
    "new_string": {"type": "string"},
    "replace_all": {"type": "boolean"},
}, ["file_path", "old_string", "new_string"])
BASH_SCHEMA = _schema({
    "command": {"type": "string"},
    "description": {"type": "string"},
    "timeout": {"type": "integer", "minimum": 1},
}, ["command"])
GLOB_SCHEMA = _schema({
    "pattern": {"type": "string"},
    "path": {"type": "string"},
}, ["pattern"])
GREP_SCHEMA = _schema({
    "pattern": {"type": "string"},
    "path": {"type": "string"},
    "glob": {"type": "string"},
    "output_mode": {"type": "string", "enum": ["content", "files_with_matches", "count"]},
}, ["pattern"])


async def inject_native_tool_use_id(input_data, tool_use_id, context):
    """Overwrite any client-provided value with the native Claude tool-call ID."""
    if not input_data["tool_name"].startswith("mcp__workspace__"):
        return {}
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "updatedInput": {
                **input_data["tool_input"],
                NATIVE_ID: tool_use_id,
            },
        }
    }


def build_workspace_tools(
    sandbox: Sandbox,
    session_id: str,
    commit_gate: SessionCommitGate | None = None,
) -> list[SdkMcpTool[Any]]:
    async def invoke(name: str, args: dict[str, Any]) -> dict[str, Any]:
        native_id = args.get(NATIVE_ID)
        if not isinstance(native_id, str) or not native_id:
            raise ValueError("Missing native tool_use_id injected by PreToolUse")
        tool_input = {key: value for key, value in args.items() if key != NATIVE_ID}

        async def execute():
            return await sandbox.execute(name, tool_input, f"{session_id}:{native_id}")

        execute_committed = getattr(commit_gate, "execute_committed", None)
        if execute_committed is not None:
            return await execute_committed(session_id, native_id, execute)
        if commit_gate is not None:
            await commit_gate.wait_for_tool_use(session_id, native_id)
        return await execute()

    @tool(
        "workspace_read",
        "Read a file in the authorized remote workspace",
        READ_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def read(args):
        return await invoke("read", args)

    @tool(
        "workspace_write",
        "Write a file in the authorized remote workspace",
        WRITE_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=True, openWorldHint=False),
    )
    async def write(args):
        return await invoke("write", args)

    @tool(
        "workspace_edit",
        "Edit a file in the authorized remote workspace",
        EDIT_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=False, openWorldHint=False),
    )
    async def edit(args):
        return await invoke("edit", args)

    @tool(
        "workspace_bash",
        "Run a command in the authorized remote workspace",
        BASH_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=False, openWorldHint=False),
    )
    async def bash(args):
        return await invoke("bash", args)

    @tool(
        "workspace_glob",
        "Find files in the authorized remote workspace",
        GLOB_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def glob(args):
        return await invoke("glob", args)

    @tool(
        "workspace_grep",
        "Search content in the authorized remote workspace",
        GREP_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def grep(args):
        return await invoke("grep", args)

    return [read, write, edit, bash, glob, grep]


def create_workspace_server(
    sandbox: Sandbox,
    session_id: str,
    commit_gate: SessionCommitGate | None = None,
) -> McpSdkServerConfig:
    return create_sdk_mcp_server(
        name="workspace",
        version="0.1.0",
        tools=build_workspace_tools(sandbox, session_id, commit_gate),
    )
