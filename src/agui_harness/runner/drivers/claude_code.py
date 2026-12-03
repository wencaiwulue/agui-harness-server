"""Claude Code harness driver implementation."""
from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
)
from claude_agent_sdk.types import (
    AssistantMessage,
    MirrorErrorMessage,
    PermissionResultAllow,
    PermissionResultDeny,
    ResultMessage,
    StreamEvent,
    TextBlock,
    ToolPermissionContext,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

from agui_harness.domain import ApprovalDecision, EngineEvent
from agui_harness.errors import HarnessError
from agui_harness.runner.drivers.base import BaseDriver


class ClaudeCodeDriver(BaseDriver):
    """Harness driver that integrates with Claude Code via the official SDK."""

    def __init__(self, spec=None, client=None):
        """Initialize the driver with optional spec and client (for testing)."""
        self.spec = spec
        self.client = client
        self.pending: dict[str, asyncio.Future] = {}
        self.pending_tool_inputs: dict[str, tuple[str, dict]] = {}
        self.queue: asyncio.Queue[EngineEvent | None] = asyncio.Queue()
        self._native_session_ref: str | None = None
        self._stream_task: asyncio.Task | None = None
        self.mirror_error = False

    async def start_session(self, spec) -> None:
        """Start a session with the given spec."""
        self.spec = spec
        if self.client is None:
            self.client = ClaudeSDKClient(options=self.options())
            await self.client.connect()

    def options(self):
        """Build ClaudeAgentOptions from the session spec."""
        env = {}
        if self.spec and self.spec.lease:
            env["ANTHROPIC_BASE_URL"] = self.spec.lease.endpoint
            env["ANTHROPIC_API_KEY"] = self.spec.lease.token

        return ClaudeAgentOptions(
            cwd=self.spec.workspace_path if self.spec else None,
            resume=self.spec.native_session_ref if self.spec else None,
            model=self.spec.model if self.spec else None,
            permission_mode="default",
            allowed_tools=[],
            setting_sources=[],
            skills=[],
            strict_mcp_config=True,
            mcp_servers={},
            plugins=[],
            include_partial_messages=True,
            can_use_tool=self._can_use_tool,
            env=env,
        )

    async def _can_use_tool(
        self, tool_name: str, tool_input: dict, context: ToolPermissionContext
    ) -> PermissionResultAllow | PermissionResultDeny:
        """Handle permission requests by pausing and waiting for approval."""
        tool_use_id = context.tool_use_id
        if tool_use_id is None:
            # Deny requests without valid tool_use_id
            return PermissionResultDeny(message="No tool_use_id available for permission request")

        future = asyncio.get_running_loop().create_future()
        self.pending[tool_use_id] = future
        self.pending_tool_inputs[tool_use_id] = (tool_name, tool_input)

        await self.queue.put(
            EngineEvent(
                "approval_requested",
                {
                    "interrupt_id": tool_use_id,
                    "engine_ref": tool_use_id,
                    "tool_call": {
                        "id": tool_use_id,
                        "name": tool_name,
                        "input": tool_input,
                    },
                },
            )
        )

        return await future

    def _resolve_single_decision(self, decision: ApprovalDecision) -> None:
        """Resolve a single approval decision.

        Args:
            decision: The approval decision to resolve

        Raises:
            KeyError: If the decision ID is not found in pending futures
        """
        future = self.pending.pop(decision.interrupt_id)
        tool_name, tool_input = self.pending_tool_inputs.pop(decision.interrupt_id, ("", {}))

        if decision.status == "cancelled":
            future.set_result(PermissionResultDeny(message="cancelled", interrupt=True))
        elif decision.approved and tool_name == "AskUserQuestion":
            answers = {}
            for question in tool_input.get("questions", []):
                options = question.get("options", [])
                answers[question["question"]] = options[0]["label"] if options else "Approve"
            future.set_result(PermissionResultAllow(updated_input={**tool_input, "answers": answers}))
        elif decision.approved:
            future.set_result(PermissionResultAllow())
        else:
            future.set_result(
                PermissionResultDeny(
                    message=decision.message or "denied",
                    interrupt=False,
                )
            )

    def resolve(self, decision: ApprovalDecision) -> None:
        """Resolve a single approval decision (for testing)."""
        self._resolve_single_decision(decision)

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        if not self.client:
            await self.start_session(self.spec)

        await self.client.query(command.prompt)

        # Start a background task to process the response stream
        self._stream_task = asyncio.create_task(self._process_stream())

        # Yield events from the queue
        while True:
            event = await self.queue.get()
            if event is None:
                break
            yield event

    async def _process_stream(self) -> None:
        """Process the response stream and convert SDK events to EngineEvents."""
        try:
            async for msg in self.client.receive_response():
                if isinstance(msg, MirrorErrorMessage):
                    self.mirror_error = True
                    await self.queue.put(EngineEvent("error", {
                        "code": "EXECUTION_UNKNOWN",
                        "message": "Native session mirror failed",
                    }))
                    hook = getattr(self, "_on_mirror_error", None)
                    if hook is not None:
                        await hook()
                # Convert StreamEvent - look for text deltas
                elif isinstance(msg, StreamEvent):
                    await self._convert_stream_event(msg)

                # Convert AssistantMessage - look for content blocks
                elif isinstance(msg, AssistantMessage):
                    await self._convert_assistant_message(msg)

                # Convert UserMessage - look for tool results
                elif isinstance(msg, UserMessage):
                    await self._convert_user_message(msg)

                # Convert ResultMessage - completion with session_id
                elif isinstance(msg, ResultMessage):
                    await self._convert_result_message(msg)

        except HarnessError as error:
            await self.queue.put(EngineEvent("error", {
                "code": error.code,
                "message": error.message,
            }))
        except Exception as error:  # noqa: BLE001
            # Catch all exceptions from external SDK to ensure proper cleanup and error redaction
            await self.queue.put(EngineEvent("error", {
                "code": "ENGINE_ERROR",
                "message": f"Claude Code stream failed ({type(error).__name__})",
            }))
        finally:
            await self.queue.put(None)

    async def _convert_stream_event(self, msg: StreamEvent) -> None:
        """Convert a StreamEvent to EngineEvents.

        Handles content_block_delta and text_delta events.
        """
        # Update native session ref if available
        if msg.session_id:
            self._native_session_ref = msg.session_id

        # Parse the raw event to find text deltas
        event = msg.event

        # Handle content_block_delta with text
        if event.get("type") == "content_block_delta":
            delta = event.get("delta", {})
            if delta.get("type") == "text_delta":
                text = delta.get("text", "")
                if text:
                    await self.queue.put(EngineEvent("text_delta", {"text": text}))

    async def _convert_assistant_message(self, msg: AssistantMessage) -> None:
        """Convert an AssistantMessage to EngineEvents.

        Handles ToolUseBlock content blocks.
        """
        # Update native session ref if available
        if msg.session_id:
            self._native_session_ref = msg.session_id

        # Process content blocks
        for block in msg.content:
            # Convert ToolUseBlock to tool_call event
            if isinstance(block, ToolUseBlock):
                await self.queue.put(
                    EngineEvent(
                        "tool_call",
                        {
                            "id": block.id,
                            "name": block.name,
                            "input": block.input,
                        },
                    )
                )
            # Convert TextBlock to text_delta
            elif isinstance(block, TextBlock) and block.text:
                await self.queue.put(EngineEvent("text_delta", {"text": block.text}))

    async def _convert_user_message(self, msg: UserMessage) -> None:
        """Convert a UserMessage to EngineEvents.

        Handles ToolResultBlock content.
        """
        # Handle string content
        if isinstance(msg.content, str):
            if msg.content:
                await self.queue.put(EngineEvent("text_delta", {"text": msg.content}))
        # Handle list of content blocks
        elif isinstance(msg.content, list):
            for block in msg.content:
                # Convert ToolResultBlock to tool_result event
                if isinstance(block, ToolResultBlock):
                    # Make content JSON-safe
                    content = block.content
                    if isinstance(content, list):
                        # Convert list of dicts to JSON string
                        content = json.dumps(content)
                    elif not isinstance(content, (str, type(None))):
                        # Fallback to string representation
                        content = str(content)

                    await self.queue.put(
                        EngineEvent(
                            "tool_result",
                            {
                                "id": block.tool_use_id,
                                "content": content,
                                "is_error": block.is_error or False,
                            },
                        )
                    )
                # Convert TextBlock to text_delta
                elif isinstance(block, TextBlock) and block.text:
                    await self.queue.put(EngineEvent("text_delta", {"text": block.text}))

    async def _convert_result_message(self, msg: ResultMessage) -> None:
        """Convert a ResultMessage to EngineEvents.

        Handles session_id and error states.
        """
        # Update and store native session ref
        if msg.session_id:
            self._native_session_ref = msg.session_id

        # Emit session_ref event
        await self.queue.put(EngineEvent("session_ref", {"reference": msg.session_id}))

        # Handle error case
        if msg.is_error:
            await self.queue.put(EngineEvent("error", {
                "code": "ENGINE_ERROR",
                "message": "Claude Code execution failed",
            }))
        else:
            # Normal completion
            await self.queue.put(EngineEvent("completed"))

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve approval decisions and yield events."""
        # Process each decision with error handling for invalid IDs
        for decision in decisions:
            try:
                self._resolve_single_decision(decision)
            except KeyError:
                # Preserve pending futures on invalid IDs, just skip
                pass

        # Continue processing from the queue if stream is still active
        if self._stream_task and not self._stream_task.done():
            while True:
                event = await self.queue.get()
                if event is None:
                    break
                yield event

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""
        if self.client:
            await self.client.interrupt()

        # Deny all pending permissions
        for tool_use_id, future in list(self.pending.items()):
            if not future.done():
                future.set_result(PermissionResultDeny(message="cancelled", interrupt=True))
        self.pending_tool_inputs.clear()

    async def close(self) -> None:
        """Close the driver and clean up resources."""
        # Cancel the stream task if it's running
        if self._stream_task and not self._stream_task.done():
            self._stream_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._stream_task, timeout=5.0)

        # Deny any pending permissions
        for tool_use_id, future in list(self.pending.items()):
            if not future.done():
                future.set_result(PermissionResultDeny(message="closed", interrupt=True))
        self.pending_tool_inputs.clear()

        # Disconnect the client
        if self.client:
            await self.client.disconnect()
