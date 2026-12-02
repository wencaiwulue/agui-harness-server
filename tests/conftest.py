import socket
import subprocess
import time
import uuid
from datetime import UTC

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from agui_harness.config import Settings
from agui_harness.store.sqlite import SQLiteStore


@pytest.fixture(autouse=True)
def isolate_kubernetes_config(monkeypatch):
    """Keep fake-driven tests independent of the developer's kubeconfig."""
    monkeypatch.setattr("kubernetes.config.load_incluster_config", lambda: None)
    monkeypatch.setattr("kubernetes.config.load_kube_config", lambda: None)


@pytest_asyncio.fixture
async def store(tmp_path):
    database = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await database.migrate()
    yield database
    await database.close()


@pytest.fixture
def fake_execution():
    from agui_harness.testing.fakes import FakeExecutionBackend
    return FakeExecutionBackend()


@pytest.fixture
def fake_credentials():
    from agui_harness.testing.fakes import FakeCredentialBroker
    return FakeCredentialBroker()


@pytest.fixture
def workspace_provider():
    from agui_harness.workspace.pvc import PvcWorkspaceProvider
    return PvcWorkspaceProvider(pvc_prefix="ah", named={})


@pytest.fixture
def settings():
    return Settings(per_user_active_runs=2, engine_models={"claude_code": [], "codex": []})


@pytest.fixture
def run_service(store, fake_execution, fake_credentials, workspace_provider, settings):
    from agui_harness.core.run_service import RunService
    return RunService(
        store=store,
        execution=fake_execution,
        credentials=fake_credentials,
        workspace_provider=workspace_provider,
        settings=settings,
    )


@pytest.fixture
def session_spec():
    from datetime import datetime, timedelta

    from agui_harness.domain import CredentialLease, Engine, SessionSpec
    lease = CredentialLease("fake-lease", "http://litellm", "virtual-token", datetime.now(UTC) + timedelta(minutes=15))
    return SessionSpec("thread-1", "alice", Engine.CLAUDE_CODE, "/workspaces/default", "/home/harness", "ah-user-alice", None, lease)


@pytest.fixture
def approval_service(run_service, store, fake_execution, fake_credentials):
    from agui_harness.core.approval_service import ApprovalService
    return ApprovalService(store=store, runs=run_service, execution=fake_execution, credentials=fake_credentials)


@pytest.fixture
def broker():
    from agui_harness.credentials.litellm import LiteLLMCredentialBroker
    return LiteLLMCredentialBroker("http://litellm:4000", "master-secret")


@pytest.fixture
def client(run_service, approval_service):
    from agui_harness.api.app import create_app
    return TestClient(create_app(runs=run_service, approvals=approval_service))


@pytest.fixture
def backend():
    from unittest.mock import patch

    from agui_harness.execution.kubernetes_gvisor import KubernetesGVisorBackend
    from agui_harness.testing.fakes import FakeKubernetesClient

    backend = KubernetesGVisorBackend(
        k8s=FakeKubernetesClient(),
        namespace="test",
        readiness_timeout=1.0  # Short timeout for tests
    )

    # Patch the readiness check to avoid actual HTTP calls
    async def mock_wait_for_readiness(runner_url):
        pass

    with patch.object(backend, '_wait_for_readiness', side_effect=mock_wait_for_readiness):
        yield backend


@pytest.fixture
def recovery(store, fake_execution, fake_credentials, settings):
    from agui_harness.core.recovery import RecoveryService
    return RecoveryService(store, fake_execution, fake_credentials, settings)


@pytest.fixture(scope="module")
def postgres_url():
    container = f"agui-native-session-{uuid.uuid4().hex[:8]}"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    subprocess.run(
        [
            "docker", "run", "-d", "--name", container,
            "-p", f"{port}:5432",
            "-e", "POSTGRES_USER=test",
            "-e", "POSTGRES_PASSWORD=test",
            "-e", "POSTGRES_DB=test",
            "pgvector/pgvector:pg17",
        ],
        check=True,
        capture_output=True,
    )
    try:
        for _ in range(60):
            result = subprocess.run(
                ["docker", "exec", container, "pg_isready", "-U", "test"],
                check=False,
                capture_output=True,
                text=True,
            )
            if result.returncode == 0 and "accepting connections" in result.stdout:
                break
            time.sleep(1)
        else:
            raise RuntimeError("PostgreSQL did not become ready")
        yield f"postgresql+psycopg://test:test@127.0.0.1:{port}/test"
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)
