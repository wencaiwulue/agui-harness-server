import asyncio
import json
from types import SimpleNamespace

import httpx
import pytest

from agui_harness.errors import HarnessError
from agui_harness.harness.http_sandbox import HttpSandbox
from agui_harness.harness.lazy_sandbox import LazySandbox


@pytest.mark.asyncio
async def test_http_sandbox_uses_internal_token_lease_and_stable_key():
    requests = []

    async def handler(request):
        requests.append(request)
        return httpx.Response(200, json={"content": [{"type": "text", "text": "ok"}], "is_error": False})

    sandbox = HttpSandbox(
        "http://sandbox:8080",
        token="internal-only",
        lease="lease-1",
        generation="generation-2",
        transport=httpx.MockTransport(handler),
    )
    result = await sandbox.execute("read", {"file_path": "a.txt"}, "session:call-1")
    assert result["content"][0]["text"] == "ok"
    request = requests[0]
    assert request.headers["Authorization"] == "Bearer internal-only"
    payload = json.loads(request.content)
    assert payload == {
        "tool": "read",
        "input": {"file_path": "a.txt"},
        "idempotency_key": "session:call-1",
        "lease": "lease-1",
        "generation": "generation-2",
    }
    assert "ANTHROPIC_AUTH_TOKEN" not in request.content.decode()
    await sandbox.close()


@pytest.mark.asyncio
async def test_http_sandbox_errors_are_safe_and_cancel_is_supported():
    async def handler(request):
        if request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"cancelled": True})
        return httpx.Response(503, text="secret upstream response")

    sandbox = HttpSandbox("http://sandbox", token="token", lease="lease", generation="generation", transport=httpx.MockTransport(handler))
    with pytest.raises(HarnessError) as error:
        await sandbox.execute("read", {}, "call-1")
    assert error.value.code == "SANDBOX_UNAVAILABLE"
    assert "secret" not in error.value.message
    assert await sandbox.cancel("call-1") is True
    await sandbox.close()


class FakeProvider:
    def __init__(self):
        self.ensure_calls = 0
        self.close_calls = 0

    async def ensure_session(self, spec):
        self.ensure_calls += 1
        return SimpleNamespace(
            runner_url="http://sandbox",
            runner_token="internal-token",
            spec=SimpleNamespace(lease=SimpleNamespace(provider_ref="lease"), generation="generation"),
        )

    async def close(self, session):
        self.close_calls += 1


@pytest.mark.asyncio
async def test_lazy_sandbox_provisions_once_on_first_tool_and_closes():
    provider = FakeProvider()
    lazy = LazySandbox(provider, SimpleNamespace(), transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"content": [], "is_error": False})
    ))
    assert provider.ensure_calls == 0
    await asyncio.gather(*(lazy.execute("read", {}, f"call-{index}") for index in range(3)))
    assert provider.ensure_calls == 1
    await lazy.close()
    assert provider.close_calls == 1
