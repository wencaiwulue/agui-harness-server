import pytest

from agui_harness.config import Settings
from agui_harness.core.bootstrap import build_services


def test_build_services_raises_value_error_when_litellm_master_key_empty():
    settings = Settings(litellm_master_key="")
    with pytest.raises(ValueError, match="LiteLLM master key must be provided"):
        build_services(settings)


def test_build_services_rejects_sqlite_and_legacy_direct_mode():
    with pytest.raises(ValueError, match="PostgreSQL database_url is required"):
        build_services(Settings(
            database_url="sqlite+aiosqlite:///:memory:",
            litellm_master_key="test-master-key",
            always_on_enabled=True,
        ))
    with pytest.raises(ValueError, match="always_on_enabled must be True"):
        build_services(Settings(
            database_url="postgresql+psycopg://localhost/test",
            litellm_master_key="test-master-key",
            always_on_enabled=False,
        ))


def test_build_services_uses_native_harness_and_credential_free_sandbox():
    settings = Settings(
        database_url="postgresql+psycopg://localhost/test",
        litellm_master_key="test-master-key",
        always_on_enabled=True,
        pvc_prefix="ah",
        named_workspaces={},
        sandbox_image="custom-sandbox:latest",
        runtime_class_name="runsc-custom",
    )
    runs, approvals, recovery = build_services(settings)

    from agui_harness.store.postgres import PostgresStore
    assert isinstance(runs.store, PostgresStore)
    assert runs.store is approvals.store

    from agui_harness.credentials.litellm import LiteLLMCredentialBroker
    assert isinstance(runs.credentials, LiteLLMCredentialBroker)
    assert runs.credentials is approvals.credentials
    assert runs.credentials.master_key == "test-master-key"

    from agui_harness.execution.kubernetes_sandbox import KubernetesSandboxBackend
    from agui_harness.execution.native import NativeExecutionBackend
    assert isinstance(runs.execution, NativeExecutionBackend)
    assert isinstance(runs.execution.sandbox_provider, KubernetesSandboxBackend)
    assert runs.execution is approvals.execution
    assert runs.execution.sandbox_provider.image == "custom-sandbox:latest"
    assert runs.execution.sandbox_provider.runtime_class_name == "runsc-custom"

    from agui_harness.harness.factory import HarnessFactory
    assert isinstance(runs.execution.harness_factory, HarnessFactory)
    assert runs.execution.harness_factory.provider is runs.execution.sandbox_provider
    assert runs.execution.harness_factory.database_url == settings.database_url

    from agui_harness.core.recovery import RecoveryService
    assert isinstance(recovery, RecoveryService)


@pytest.mark.asyncio
async def test_build_services_selects_codex_harness(session_spec):
    from dataclasses import replace

    from agui_harness.domain import Engine
    from agui_harness.runner.drivers.codex import CodexDriver

    settings = Settings(
        database_url="postgresql+psycopg://localhost/test",
        litellm_master_key="test-master-key",
        always_on_enabled=True,
    )
    runs, _, _ = build_services(settings)
    session = await runs.execution.ensure_session(replace(
        session_spec,
        engine=Engine.CODEX,
    ))

    driver = runs.execution._driver(session)

    assert isinstance(driver, CodexDriver)
    await driver.close()
