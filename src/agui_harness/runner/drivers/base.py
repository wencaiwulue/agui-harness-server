"""Base harness driver implementation."""
from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from agui_harness.domain import EngineEvent
from agui_harness.runner.protocol import HarnessDriver


class BaseDriver(HarnessDriver):
    """Base class for harness drivers."""

    async def start_session(self, spec: Any) -> None:
        """Start a session with the given spec."""

    async def start_turn(self, command: Any) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        yield EngineEvent("completed")

    async def resolve_approval(self, run_id: str, decisions: Any) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision and yield events."""
        yield EngineEvent("completed")

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""

    async def close(self) -> None:
        """Close the driver and clean up resources."""
