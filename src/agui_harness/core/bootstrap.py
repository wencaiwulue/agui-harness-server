from __future__ import annotations

from typing import Any

from agui_harness.config import Settings
from agui_harness.ports.store import StateStore


def build_services(settings: Settings) -> tuple[Any, Any, Any]:
    """
    Build production services with real adapters.
    """
    # Validate LiteLLM master key is provided
    if not settings.litellm_master_key:
        raise ValueError("LiteLLM master key must be provided")

    # Lazy imports to avoid circular dependencies
    from kubernetes import client, config

    from agui_harness.core.approval_service import ApprovalService
    from agui_harness.core.recovery import RecoveryService
    from agui_harness.core.run_service import RunService
    from agui_harness.credentials.litellm import LiteLLMCredentialBroker
    from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
    from agui_harness.store.sqlite import SQLiteStore
    from agui_harness.workspace.pvc import PvcWorkspaceProvider

    # Create real store and credentials
    store: StateStore
    if settings.database_url.startswith("postgresql"):
        from agui_harness.store.postgres import PostgresStore
        store = PostgresStore(settings.database_url)
    else:
        store = SQLiteStore(settings.database_url)
    credentials = LiteLLMCredentialBroker(settings.litellm_base_url, settings.litellm_master_key)

    # Load Kubernetes config
    try:
        config.load_incluster_config()
    except config.ConfigException:
        # Fall back to kubeconfig if not in cluster
        config.load_kube_config()

    # Create execution backend and workspace provider
    execution = KubernetesGVisorBackend(
        client.CoreV1Api(),
        settings.k8s_namespace,
        image=settings.runner_image,
        runtime_class_name=settings.runtime_class_name,
    )
    workspace_provider = PvcWorkspaceProvider(pvc_prefix=settings.pvc_prefix, named=settings.named_workspaces or {})

    # Create services
    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)
    recovery = RecoveryService(store, execution, credentials, settings)

    return runs, approvals, recovery
