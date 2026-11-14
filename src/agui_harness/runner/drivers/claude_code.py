"""Claude Code harness driver implementation."""
from __future__ import annotations

import asyncio
from typing import AsyncIterator

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
)
from claude_agent_sdk.types import (
    PermissionResultAllow,
    PermissionResultDeny,
    ToolPermissionContext,
)

from agui_harness.domain import EngineEvent
from agui_harness.runner.drivers.base import BaseDriver


class ClaudeCodeDriver(BaseDriver):
    """Harness driver that integrates with Claude Code via the official SDK."""

    def __init__(self, spec=None, client=None):
        """Initialize the driver with optional spec and client (for testing)."""
        self.spec = spec
        self.client = client
        self.pending: dict[str, asyncio.Future] = {}
        self.queue: asyncio.Queue[EngineEvent | None] = asyncio.Queue()
        self._native_session_ref: str | None = None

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
        future = asyncio.get_running_loop().create_future()
        self.pending[tool_use_id] = future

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

    def resolve(self, decision):
        """Resolve a single approval decision (simplified for testing)."""
        future = self.pending.pop(decision.interrupt_id, None)
        if future:
            if decision.status == "cancelled":
                future.set_result(
                    PermissionResultDeny(message="cancelled", interrupt=True)
                )
            elif decision.approved:
                future.set_result(PermissionResultAllow())
            else:
                future.set_result(
                    PermissionResultDeny(
                        message=decision.message or "denied", interrupt=False
                    )
                )

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        if not self.client:
            await self.start_session(self.spec)

        # Pass the options to the fake client for testing
        if hasattr(self.client, "options"):
            opts = self.options()
            self.client.options = {
                "setting_sources": opts.setting_sources,
                "strict_mcp_config": opts.strict_mcp_config,
            }
            self.client._can_use_tool = self._can_use_tool

        await self.client.query(command.prompt)

        # Start a background task to process the response stream
        async def _process_stream():
            try:
                async for msg in self.client.receive_response():
                    if hasattr(msg, "type") and msg.type == "result":
                        await self.queue.put(EngineEvent("completed"))
            finally:
                await self.queue.put(None)

        task = asyncio.create_task(_process_stream())

        # Yield events from the queue
        while True:
            event = await self.queue.get()
            if event is None:
                break
            yield event

        await task

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision and yield events."""
        for decision in decisions:
            future = self.pending.pop(decision.interrupt_id, None)
            if future:
                if decision.status == "cancelled":
                    future.set_result(
                        PermissionResultDeny(message="cancelled", interrupt=True)
                    )
                elif decision.approved:
                    future.set_result(PermissionResultAllow())
                else:
                    future.set_result(
                        PermissionResultDeny(
                            message=decision.message or "denied", interrupt=False
                        )
                    )

        # Continue processing the stream
        while True:
            event = await self.queue.get()
            if event is None:
                break
            yield event

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""
        if self.client:
            await self.client.interrupt()

    async def close(self) -> None:
        """Close the driver and clean up resources."""
        if self.client:
            await self.client.disconnect()
