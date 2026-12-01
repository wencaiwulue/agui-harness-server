import asyncio
from typing import Any

import httpx

from agui_harness.errors import HarnessError
from agui_harness.harness.http_sandbox import HttpSandbox
from agui_harness.harness.ports import Sandbox


class LazySandbox(Sandbox):
    def __init__(self, provider, spec, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.provider = provider
        self.spec = spec
        self.transport = transport
        self.session = None
        self.client: HttpSandbox | None = None
        self.lock = asyncio.Lock()

    async def _ensure_client(self) -> HttpSandbox:
        async with self.lock:
            if self.client is None:
                session = await self.provider.ensure_session(self.spec)
                if session.runner_token is None:
                    raise HarnessError("SANDBOX_UNAVAILABLE", "Sandbox authentication is unavailable", 503)
                self.session = session
                self.client = HttpSandbox(
                    session.runner_url,
                    token=session.runner_token,
                    lease=session.spec.lease.provider_ref,
                    generation=session.spec.generation,
                    transport=self.transport,
                )
            return self.client

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        client = await self._ensure_client()
        return await client.execute(tool, input, idempotency_key)

    async def cancel(self, idempotency_key: str) -> bool:
        if self.client is None:
            return False
        return await self.client.cancel(idempotency_key)

    async def close(self) -> None:
        async with self.lock:
            if self.client is not None:
                await self.client.close()
                self.client = None
            if self.session is not None:
                await self.provider.close(self.session)
                self.session = None
