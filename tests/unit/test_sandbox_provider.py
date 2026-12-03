from pathlib import Path

import httpx
import pytest

from agui_harness.domain import ToolCall, WorkspaceLease
from agui_harness.execution.kubernetes_sandbox import KubernetesSandboxBackend
from agui_harness.sandbox.service import SandboxService
from agui_harness.testing.fakes import FakeKubernetesClient
from agui_harness.workspace.pvc import PvcWorkspaceProvider


@pytest.mark.asyncio
async def test_gvisor_provider_uses_lease_and_cleans_up_idempotently(monkeypatch):
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(200, json={"content": [{"type": "text", "text": "ok"}], "is_error": False})

    transport = httpx.MockTransport(handler)
    backend = KubernetesSandboxBackend(
        k8s=FakeKubernetesClient(), namespace="test", transport=transport,
    )

    async def ready(_):
        return None

    monkeypatch.setattr(backend, "_wait_for_readiness", ready)
    lease = WorkspaceLease("alice", "alice:default", "pvc-alice", 3, "attempt-4")
    handle = await backend.provision(lease)
    pod = backend.k8s.created_pods[0]
    assert pod.spec.runtime_class_name == "gvisor"
    assert pod.spec.automount_service_account_token is False
    environment = {item.name: item.value for item in pod.spec.containers[0].env}
    assert environment["AH_FENCING_GENERATION"] == "3"
    assert environment["AH_EXECUTION_TOKEN"] == "attempt-4"
    assert "UPSTREAM_TOKEN" not in environment
    call = ToolCall("call-1", "s1", "t1", "read", {"file_path": "a.txt"}, "s1:call-1", False)
    result = await backend.execute(handle, call)
    assert result.is_error is False
    await backend.destroy(handle)
    await backend.destroy(handle)
    assert [name for name, _ in backend.k8s.deleted_pods].count(handle.id) == 1
    assert seen["request"].headers["Authorization"].startswith("Bearer ")


@pytest.mark.asyncio
async def test_workspace_provider_acquire_renew_release():
    provider = PvcWorkspaceProvider("ah-user", {})
    lease = await provider.acquire("alice", "default", 2, "attempt-1")
    assert lease.pvc_name == "ah-user-alice"
    renewed = await provider.renew(lease, "attempt-2")
    assert renewed.execution_token == "attempt-2"
    await provider.release(renewed)
    assert provider.leases == {}


@pytest.mark.asyncio
async def test_lazy_sandbox_uses_provider_port_only():
    source = Path("src/agui_harness/harness/lazy_sandbox.py").read_text()
    assert "HttpSandbox" not in source
    assert "provider.provision" in source
    assert "provider.execute" in source


@pytest.mark.asyncio
async def test_sandbox_service_uses_injected_result_store(tmp_path):
    class Results:
        async def get(self, key):
            return {"content": [{"type": "text", "text": "cached"}], "is_error": False}

        async def put(self, key, value):
            raise AssertionError("cached result must not be written twice")

    service = SandboxService(tmp_path, result_store=Results())
    result = await service.execute("write", {"file_path": "a.txt", "content": "new"}, "key-1")
    assert result["content"][0]["text"] == "cached"
    assert not (tmp_path / "a.txt").exists()
