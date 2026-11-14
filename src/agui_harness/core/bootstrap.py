from __future__ import annotations
from typing import Any
from agui_harness.config import Settings


def build_services(settings: Settings) -> tuple[Any, Any, Any]:
    """
    Build production services with real adapters.
    """
    # Validate LiteLLM master key is provided
    if not settings.litellm_master_key:
        raise ValueError("LiteLLM master key must be provided")

    # Lazy imports to avoid circular dependencies
    from agui_harness.core.run_service import RunService
    from agui_harness.core.approval_service import ApprovalService
    from agui_harness.store.sqlite import SQLiteStore
    from agui_harness.credentials.litellm import LiteLLMCredentialBroker

    # Create real store and credentials
    store = SQLiteStore(settings.database_url)
    credentials = LiteLLMCredentialBroker(settings.litellm_base_url, settings.litellm_master_key)

    # Execution and recovery will be wired in later tasks
    execution = None
    workspace_provider = None
    recovery = None

    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)

    return runs, approvals, recovery
