from __future__ import annotations
from typing import Any
from agui_harness.config import Settings


def build_services(settings: Settings) -> tuple[Any, Any, Any]:
    """
    Build production services with real adapters.
    Note: Adapters will be implemented in later tasks.
    """
    # Lazy imports to avoid circular dependencies and allow adapters to be added later
    from agui_harness.core.run_service import RunService
    from agui_harness.core.approval_service import ApprovalService

    # For now, these will fail without real adapters, but the wiring path is complete
    # The actual adapters will be added in their respective tasks
    store = None  # Will be SQLiteStore in production
    execution = None  # Will be real execution backend
    credentials = None  # Will be real credential broker
    workspace_provider = None  # Will be real workspace provider

    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)
    recovery = None  # Will be recovery service

    return runs, approvals, recovery
