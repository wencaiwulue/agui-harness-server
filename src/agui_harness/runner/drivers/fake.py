"""Fake harness driver for testing."""
from __future__ import annotations
from typing import AsyncIterator
from agui_harness.domain import EngineEvent


class FakeDriver:
    """Fake driver that yields predefined events."""

    def __init__(self, events: list[EngineEvent]):
        """Initialize with events to yield."""
        self.events = events

    async def start_session(self, spec) -> None:
        """Start a session - no-op for fake."""
        return None

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn and yield the predefined events."""
        for event in self.events:
            yield event

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval - yields tool_result and completed."""
        yield EngineEvent("tool_result", {"id": "tc1", "content": "approved"})
        yield EngineEvent("completed")

    async def cancel(self, run_id: str) -> None:
        """Cancel - no-op for fake."""
        return None

    async def close(self) -> None:
        """Close - no-op for fake."""
        return None
