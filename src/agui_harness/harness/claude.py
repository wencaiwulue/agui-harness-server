from pathlib import Path
from typing import cast

from claude_agent_sdk import ClaudeAgentOptions
from claude_agent_sdk.types import CanUseTool, HookMatcher, SessionStore

from agui_harness.harness.ports import Sandbox, SessionCommitGate
from agui_harness.harness.tools import (
    create_workspace_server,
    inject_native_tool_use_id,
)


def build_claude_options(
    *,
    session_store: SessionStore,
    sandbox: Sandbox,
    session_id: str,
    model: str | None,
    cwd: Path,
    env: dict[str, str],
    can_use_tool: CanUseTool | None,
    resume: bool,
    commit_gate: SessionCommitGate | None = None,
) -> ClaudeAgentOptions:
    return ClaudeAgentOptions(
        tools=[],
        mcp_servers={"workspace": create_workspace_server(
            sandbox,
            session_id,
            commit_gate=commit_gate if commit_gate is not None else cast(SessionCommitGate, session_store),
        )},
        hooks={
            "PreToolUse": [HookMatcher(
                matcher="mcp__workspace__.*",
                hooks=[inject_native_tool_use_id],
                on_failure="block",
            )]
        },
        permission_mode="default",
        can_use_tool=can_use_tool,
        session_store=session_store,
        session_store_flush="eager",
        session_id=None if resume else session_id,
        resume=session_id if resume else None,
        model=model,
        cwd=cwd,
        env=env,
        setting_sources=[],
        strict_mcp_config=True,
        plugins=[],
        include_partial_messages=False,
        skills=[],
    )
