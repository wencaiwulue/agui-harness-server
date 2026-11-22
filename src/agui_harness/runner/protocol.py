"""Session Runner protocol."""
from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Protocol

from agui_harness.domain import EngineEvent


class HarnessDriver(Protocol):
    """Protocol for harness execution drivers."""

    async def start_session(self, spec: Any) -> None:
        """Start a session with the given spec."""
        ...

    def start_turn(self, command: Any) -> AsyncIterator[EngineEvent]:
        """Start a turn with the given command and yield events."""
        ...

    def resolve_approval(self, run_id: str, decisions: Any) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision and yield events."""
        ...

    async def cancel(self, run_id: str) -> None:
        """Cancel the specified run."""
        ...

    async def close(self) -> None:
        """Close the driver and clean up resources."""
        ...
