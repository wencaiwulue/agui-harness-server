"""Base harness driver implementation."""
from __future__ import annotations
from typing import AsyncIterator
from agui_harness.domain import EngineEvent
from agui_harness.runner.protocol import HarnessDriver


class BaseDriver(HarnessDriver):
    """Base class for harness drivers."""

    async def start_session(self, spec) -> None:
        """Start a session with the given spec."""
        pass

    async def start_turn(self, command) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        yield EngineEvent("completed")

    async def resolve_approval(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision and yield events."""
        yield EngineEvent("completed")

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""
        pass

    async def close(self) -> None:
        """Close the driver and clean up resources."""
        pass
