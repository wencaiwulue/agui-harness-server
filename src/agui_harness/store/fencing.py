"""Execution fencing based on workflow_run_id and event_id.

Uses ContextVar to propagate fencing context through asyncio tasks.
"""
from __future__ import annotations
from contextvars import ContextVar
from typing import Tuple, Optional


# ContextVar for current fencing context: (event_id, workflow_run_id)
_fencing_context: ContextVar[Tuple[Optional[str], Optional[str]]] = ContextVar(
    'fencing_context',
    default=(None, None)
)


class FencedExecutionError(Exception):
    """Raised when a stale worker attempts to write with mismatched fencing token."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


def set_fencing_context(event_id: Optional[str], workflow_run_id: Optional[str]) -> None:
    """Set the current fencing context.

    Args:
        event_id: The inbox event ID being processed
        workflow_run_id: The Temporal workflow run ID (fencing token)
    """
    _fencing_context.set((event_id, workflow_run_id))


def get_fencing_context() -> Tuple[Optional[str], Optional[str]]:
    """Get the current fencing context.

    Returns:
        Tuple of (event_id, workflow_run_id), both may be None
    """
    return _fencing_context.get()


def clear_fencing_context() -> None:
    """Clear the current fencing context."""
    _fencing_context.set((None, None))
