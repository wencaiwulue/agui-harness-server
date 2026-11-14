"""Fake harness driver for testing."""
from __future__ import annotations
from typing import AsyncIterator
from agui_harness.domain import EngineEvent
from agui_harness.runner.drivers.base import BaseDriver


class FakeDriver(BaseDriver):
    """Fake driver that yields predefined events."""

    def __init__(self, events: list[EngineEvent]):
        """Initialize with events to yield."""
        super().__init__()
        self.events = events
        self.resume_events: list[EngineEvent] = [
            EngineEvent("tool_result", {"id": "tc1", "content": "approved"}),
            EngineEvent("completed"),
        ]

    async def start_session(self, spec) -> None:
        """Start a session - no-op for fake."""
        pass

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn and yield the predefined events."""
        for event in self.events:
            yield event

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval - yields tool_result and completed."""
        for event in self.resume_events:
            yield event

    async def cancel(self, run_id: str) -> None:
        """Cancel - no-op for fake."""
        pass

    async def close(self) -> None:
        """Close - no-op for fake."""
        pass
