import asyncio
import json
import os
import tempfile
import uuid
from pathlib import Path
from typing import Any

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeSDKClient,
    PermissionResultAllow,
    PermissionResultDeny,
    TextBlock,
    project_key_for_directory,
)

from agui_harness.harness.claude import build_claude_options
from agui_harness.session.postgres import PostgresSessionStore


class SmokeSandbox:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any], str]] = []

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        self.calls.append((tool, input, idempotency_key))
        return {"content": [{"type": "text", "text": "native-tool-ok"}]}


async def allow_workspace(tool_name, tool_input, context):
    if tool_name.startswith("mcp__workspace__"):
        return PermissionResultAllow()
    return PermissionResultDeny(message="Only fixed workspace tools are allowed")


async def run_turn(options, prompt: str) -> str:
    async with ClaudeSDKClient(options=options) as client:
        await client.query(prompt)
        parts: list[str] = []
        async for message in client.receive_response():
            if isinstance(message, AssistantMessage):
                parts.extend(block.text for block in message.content if isinstance(block, TextBlock))
        return "\n".join(parts)


async def main() -> None:
    database_url = os.environ.get("AH_TEST_DATABASE_URL")
    base_url = os.environ.get("AH_TEST_ANTHROPIC_BASE_URL")
    token = os.environ.get("AH_TEST_ANTHROPIC_AUTH_TOKEN")
    missing = [
        name
        for name, value in (
            ("AH_TEST_DATABASE_URL", database_url),
            ("AH_TEST_ANTHROPIC_BASE_URL", base_url),
            ("AH_TEST_ANTHROPIC_AUTH_TOKEN", token),
        )
        if not value
    ]
    if missing:
        raise SystemExit(f"Missing required test environment: {', '.join(missing)}")

    model = os.environ.get("AH_TEST_CLAUDE_MODEL", "claude-default")
    session_id = str(uuid.uuid4())
    marker = f"native-resume-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix="native-claude-smoke-") as temporary:
        root = Path(temporary)
        workspace = root / "workspace"
        workspace.mkdir()
        project_key = project_key_for_directory(workspace)
        key = {"project_key": project_key, "session_id": session_id}
        store = PostgresSessionStore(database_url, "native-smoke", project_key)
        await store.migrate()
        try:
            first_sandbox = SmokeSandbox()
            first_options = build_claude_options(
                session_store=store,
                sandbox=first_sandbox,
                session_id=session_id,
                model=model,
                cwd=workspace,
                env={
                    "ANTHROPIC_BASE_URL": base_url,
                    "ANTHROPIC_AUTH_TOKEN": token,
                    "CLAUDE_CONFIG_DIR": str(root / "first-config"),
                },
                can_use_tool=allow_workspace,
                resume=False,
            )
            await run_turn(
                first_options,
                f'Call mcp__workspace__workspace_read with file_path="marker.txt". '
                f'Remember this exact marker for the next turn: {marker}',
            )
            assert first_sandbox.calls, "Native Claude did not invoke the fixed remote tool"
            assert first_sandbox.calls[0][2].startswith(f"{session_id}:")
            entries = await store.load(key)
            assert entries, "Native transcript was not mirrored"

            second_sandbox = SmokeSandbox()
            second_options = build_claude_options(
                session_store=store,
                sandbox=second_sandbox,
                session_id=session_id,
                model=model,
                cwd=workspace,
                env={
                    "ANTHROPIC_BASE_URL": base_url,
                    "ANTHROPIC_AUTH_TOKEN": token,
                    "CLAUDE_CONFIG_DIR": str(root / "second-config"),
                },
                can_use_tool=allow_workspace,
                resume=True,
            )
            response = await run_turn(
                second_options,
                "Repeat the exact native-resume marker from the previous turn. Do not call tools.",
            )
            assert marker in response, "Recovered native session did not contain the marker"
            assert not second_sandbox.calls

            print(json.dumps({
                "status": "ok",
                "session_id": session_id,
                "native_entries": len(entries),
                "remote_tool_calls": len(first_sandbox.calls),
            }))
        finally:
            await store.delete(key)
            await store.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:  # noqa: BLE001 - prevent secret-bearing test tracebacks at this boundary
        raise SystemExit("Native session smoke failed; no credentials were printed") from None
