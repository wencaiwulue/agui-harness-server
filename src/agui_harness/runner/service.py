"""Session Runner service."""
from __future__ import annotations
from typing import AsyncIterator
from dataclasses import replace
from agui_harness.domain import EngineEvent, StartRunCommand


class RunnerService:
    """Service that manages the runner driver and event streams."""

    def __init__(self, driver, spec=None):
        """Initialize with driver and optional spec."""
        self.driver = driver
        self.spec = spec

    async def start(self, command: StartRunCommand) -> AsyncIterator[EngineEvent]:
        """Start a run with the given command."""
        spec = replace(self.spec, native_session_ref=command.native_session_ref) if self.spec is not None else command
        await self.driver.start_session(spec)
        async for event in self.driver.start_turn(command):
            yield event

    async def resolve(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision."""
        async for event in self.driver.resolve_approval(run_id, decisions):
            yield event
