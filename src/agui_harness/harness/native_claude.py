import asyncio
import contextlib
import hashlib
import json
import re
import uuid
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from claude_agent_sdk import project_key_for_directory
from claude_agent_sdk.types import (
    AssistantMessage,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

from agui_harness.domain import (
    CONTINUATION_PROMPT,
    StartRunCommand,
    ToolCall,
    ToolResult,
    TurnCommand,
    TurnKind,
)
from agui_harness.errors import HarnessError
from agui_harness.harness.claude import build_claude_options
from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver


def _block_type(block) -> str:
    name = type(block).__name__
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name.removesuffix("Block")).lower()


def _content(content):
    if isinstance(content, str):
        return content
    return [{**asdict(block), "type": _block_type(block)} for block in content]


def _native_entry(msg, session_id: str, cwd: Path) -> dict:
    role = "assistant" if isinstance(msg, AssistantMessage) else "user"
    entry: dict[str, Any] = {
        "cwd": str(cwd),
        "type": role,
        "uuid": msg.uuid or str(uuid.uuid4()),
        "sessionId": getattr(msg, "session_id", None) or session_id,
        "timestamp": datetime.now(UTC).isoformat(),
        "message": {"type": "message", "role": role, "content": _content(msg.content)},
    }
    if isinstance(msg, AssistantMessage):
        entry["message"]["model"] = msg.model
        for source, target in (
            (msg.message_id, "id"),
            (msg.stop_reason, "stop_reason"),
            (msg.usage, "usage"),
        ):
            if source is not None:
                entry["message"][target] = source
    if isinstance(msg, UserMessage) and msg.tool_use_result is not None:
        entry["toolUseResult"] = msg.tool_use_result
    return entry


class _NativeCommitGate:
    def __init__(self, driver, store) -> None:
        self.driver = driver
        self.store = store

    def _raise_if_failed(self) -> None:
        if self.driver.commit_error is not None:
            raise self.driver.commit_error
        if self.driver.mirror_error:
            raise HarnessError("EXECUTION_UNKNOWN", "Native transcript commit is unavailable", 500)

    async def wait_for_tool_use(self, session_id, tool_use_id, *, timeout=10.0) -> None:
        self._raise_if_failed()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            await self.driver._flush_transcript()
            self._raise_if_failed()
            remaining = max(0.01, min(0.1, deadline - loop.time()))
            try:
                await self.store.wait_for_tool_use(session_id, tool_use_id, timeout=remaining)
                self._raise_if_failed()
                self.driver.pending_tool_inputs.pop(tool_use_id, None)
                return
            except HarnessError as error:
                if error.code != "EXECUTION_UNKNOWN" or loop.time() >= deadline:
                    raise
            await asyncio.sleep(0.02)

    async def execute_committed(self, session_id, tool_use_id, action):
        await self.wait_for_tool_use(session_id, tool_use_id)
        self._raise_if_failed()
        return await action()


class NativeClaudeDriver(ClaudeCodeDriver):
    """Run native Claude Code in the Harness, with all workspace tools remote."""

    def __init__(self, spec, session_store_factory, sandbox) -> None:
        super().__init__(spec)
        self.session_store_factory = session_store_factory
        self.sandbox = sandbox
        self.commit_error: HarnessError | None = None
        self.native_session_id = spec.native_session_ref or str(uuid.uuid4())
        workspace_key = hashlib.sha256(f"{spec.user_id}:{spec.pvc_name}".encode()).hexdigest()
        self.virtual_cwd = Path("/tmp/agui-harness/projects") / workspace_key
        self.claude_config_dir = Path("/tmp/agui-harness/claude-config")
        self.session_store = session_store_factory(project_key_for_directory(self.virtual_cwd))

    def options(self):
        env = {}
        if self.spec.lease:
            env = {
                "ANTHROPIC_BASE_URL": self.spec.lease.endpoint,
                "ANTHROPIC_AUTH_TOKEN": self.spec.lease.token,
            }
        env["CLAUDE_CONFIG_DIR"] = str(self.claude_config_dir)
        return build_claude_options(
            session_store=self.session_store,
            sandbox=self.sandbox,
            session_id=self.native_session_id,
            model=self.spec.model,
            cwd=self.virtual_cwd,
            env=env,
            can_use_tool=self._can_use_tool,
            resume=self.spec.native_session_ref is not None,
            commit_gate=_NativeCommitGate(self, self.session_store),
        )

    async def _flush_transcript(self) -> None:
        query = getattr(self.client, "_query", None)
        batcher = getattr(query, "_transcript_mirror_batcher", None)
        if batcher is not None:
            await batcher.flush()

    async def _can_use_tool(self, tool_name, tool_input, context):
        # Result-time flushing alone deadlocks while a human decision is pending.
        await self._flush_transcript()
        return await super()._can_use_tool(tool_name, tool_input, context)

    async def _commit_message(self, msg) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        entry = _native_entry(msg, self.native_session_id, self.virtual_cwd)
        key = {"project_key": self.session_store.project_key, "session_id": self.native_session_id}
        try:
            await self.session_store.append(key, [entry])
        except HarnessError as error:
            self.commit_error = error
            raise
        except Exception:  # noqa: BLE001 - external store errors become safe execution errors
            self.commit_error = HarnessError(
                "EXECUTION_UNKNOWN",
                "Native transcript commit is unavailable",
                500,
            )
            raise self.commit_error from None

    async def _wait_for_commit(self, entry_uuid: str | None) -> None:
        if entry_uuid:
            await self._flush_transcript()
            await self.session_store.wait_for_uuid(self.native_session_id, entry_uuid)

    async def _convert_assistant_message(self, msg) -> None:
        if msg.parent_tool_use_id is not None:
            return
        await self._commit_message(msg)
        if not any(isinstance(block, ToolUseBlock) for block in msg.content):
            await self._wait_for_commit(msg.uuid)
        await super()._convert_assistant_message(msg)

    async def _convert_user_message(self, msg) -> None:
        if msg.parent_tool_use_id is not None:
            return
        await self._commit_message(msg)
        await self._wait_for_commit(msg.uuid)
        await super()._convert_user_message(msg)

    async def _on_mirror_error(self) -> None:
        self.mirror_error = True
        interrupt = getattr(self.client, "interrupt", None)
        if interrupt is not None:
            with contextlib.suppress(Exception):
                await interrupt()

    async def record_tool_result(self, call: ToolCall, result: ToolResult) -> None:
        """Commit an externally executed result before continuing the model."""
        content = result.content.get("content", result.content)
        message = UserMessage(
            content=[ToolResultBlock(
                tool_use_id=call.id,
                content=json.dumps(content, separators=(",", ":")),
                is_error=result.is_error,
            )],
            uuid=str(uuid.uuid4()),
        )
        await self._commit_message(message)

    async def run(self, command: TurnCommand):
        self.spec = replace(
            self.spec,
            native_session_ref=command.native_session_ref,
            generation=str(command.generation),
            execution_token=command.execution_token,
        )
        if command.native_session_ref is not None:
            self.native_session_id = command.native_session_ref
        if command.kind == TurnKind.PROMPT:
            async for event in self.start_turn(StartRunCommand(
                command.turn_id, command.prompt, command.native_session_ref,
            )):
                yield event
            return
        if self.native_session_id is None:
            raise ValueError("CONTINUE requires a native session reference")
        if self.client is None:
            await self.start_session(self.spec)
        await self.client.query(command.prompt or CONTINUATION_PROMPT)
        self._stream_task = asyncio.create_task(self._process_stream())
        while True:
            stream_event = await self.queue.get()
            if stream_event is None:
                break
            yield stream_event

    async def start_session(self, spec) -> None:
        self.spec = spec
        ensure = getattr(self.session_store, "ensure_session", None)
        if ensure is not None:
            await ensure(self.native_session_id)
        self.virtual_cwd.mkdir(parents=True, exist_ok=True)
        self.claude_config_dir.mkdir(parents=True, exist_ok=True)
        await super().start_session(spec)

    async def cancel(self, run_id: str) -> None:
        for tool_use_id in self.pending_tool_inputs:
            with contextlib.suppress(Exception):
                await self.sandbox.cancel(f"{self.native_session_id}:{tool_use_id}")
        await super().cancel(run_id)

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            await self.sandbox.close()
            await self.session_store.close()
