import pytest

from agui_harness.config import Settings
from agui_harness.core.bootstrap import build_services


def test_build_services_raises_value_error_when_litellm_master_key_empty():
    settings = Settings(litellm_master_key="")
    with pytest.raises(ValueError, match="LiteLLM master key must be provided"):
        build_services(settings)


def test_build_services_creates_real_store_and_credentials_with_valid_settings():
    settings = Settings(
        database_url="sqlite+aiosqlite:///:memory:",
        litellm_master_key="test-master-key",
        pvc_prefix="ah",
        named_workspaces={}
    )
    runs, approvals, recovery = build_services(settings)

    # Verify store is created
    from agui_harness.store.sqlite import SQLiteStore
    assert isinstance(runs.store, SQLiteStore)
    assert runs.store is approvals.store

    # Verify credentials is created
    from agui_harness.credentials.litellm import LiteLLMCredentialBroker
    assert isinstance(runs.credentials, LiteLLMCredentialBroker)
    assert runs.credentials is approvals.credentials
    assert runs.credentials.master_key == "test-master-key"
    assert runs.credentials.base_url == settings.litellm_base_url

    # Verify execution backend is created
    from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
    assert isinstance(runs.execution, KubernetesGVisorBackend)
    assert isinstance(approvals.execution, KubernetesGVisorBackend)
    assert runs.execution is approvals.execution

    settings.runner_image = "custom-runner:latest"
    settings.runtime_class_name = "runsc-custom"
    runs, _, _ = build_services(settings)
    assert runs.execution.image == "custom-runner:latest"
    assert runs.execution.runtime_class_name == "runsc-custom"

    # Verify recovery service is created
    from agui_harness.core.recovery import RecoveryService
    assert isinstance(recovery, RecoveryService)
