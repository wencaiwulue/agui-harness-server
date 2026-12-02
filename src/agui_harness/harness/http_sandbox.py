from typing import Any

import httpx

from agui_harness.errors import HarnessError
from agui_harness.harness.ports import Sandbox


class HttpSandbox(Sandbox):
    def __init__(
        self,
        base_url: str,
        *,
        token: str,
        lease: str,
        generation: str,
        execution_token: str = "",
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.lease = lease
        self.generation = generation
        self.execution_token = execution_token
        self.transport = transport
        self.client: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self.client is None:
            self.client = httpx.AsyncClient(
                timeout=httpx.Timeout(600.0, connect=10.0),
                trust_env=False,
                transport=self.transport,
            )
        return self.client

    def _payload(self, tool: str, input: dict[str, Any], key: str) -> dict[str, Any]:
        payload = {
            "tool": tool,
            "input": input,
            "idempotency_key": key,
            "lease": self.lease,
            "generation": self.generation,
        }
        if self.execution_token:
            payload["execution_token"] = self.execution_token
        return payload

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        try:
            response = await self._client().post(
                f"{self.base_url}/v1/tools/execute",
                json=self._payload(tool, input, idempotency_key),
                headers={"Authorization": f"Bearer {self.token}"},
            )
            response.raise_for_status()
            result = response.json()
            if not isinstance(result, dict) or not isinstance(result.get("content"), list):
                raise TypeError("invalid sandbox response")
            if not isinstance(result.get("is_error", False), bool):
                raise TypeError("invalid sandbox error marker")
            return result
        except (httpx.HTTPError, ValueError, TypeError):
            raise HarnessError(
                "SANDBOX_UNAVAILABLE",
                "Sandbox tool execution is unavailable",
                503,
            ) from None

    async def cancel(self, idempotency_key: str) -> bool:
        try:
            response = await self._client().post(
                f"{self.base_url}/v1/tools/cancel",
                json={
                    "idempotency_key": idempotency_key,
                    "lease": self.lease,
                    "generation": self.generation,
                    **({"execution_token": self.execution_token} if self.execution_token else {}),
                },
                headers={"Authorization": f"Bearer {self.token}"},
            )
            response.raise_for_status()
            return bool(response.json().get("cancelled", False))
        except (httpx.HTTPError, ValueError, TypeError):
            raise HarnessError("SANDBOX_UNAVAILABLE", "Sandbox cancellation is unavailable", 503) from None

    async def close(self) -> None:
        if self.client is not None:
            await self.client.aclose()
            self.client = None
