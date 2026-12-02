import asyncio
from typing import Any

from agui_harness.domain import ToolCall, WorkspaceLease
from agui_harness.harness.ports import Sandbox
from agui_harness.sandbox.provider import ProviderAdapter


class LazySandbox(Sandbox):
    def __init__(self, provider, spec, *, transport=None) -> None:
        self.provider = ProviderAdapter(provider, transport=transport)
        self.spec = spec
        self.handle = None
        self.lock = asyncio.Lock()

    async def _ensure_handle(self):
        async with self.lock:
            if self.handle is None:
                lease_value = getattr(self.spec, "lease", None)
                workspace_id = lease_value.provider_ref if lease_value is not None else "default"
                lease = WorkspaceLease(
                    user_id=getattr(self.spec, "user_id", ""),
                    workspace_id=workspace_id,
                    pvc_name=getattr(self.spec, "pvc_name", ""),
                    generation=int(getattr(self.spec, "generation", "1")),
                    execution_token=getattr(self.spec, "execution_token", ""),
                    workspace_path=getattr(self.spec, "workspace_path", "/workspaces/default"),
                )
                self.handle = await self.provider.provision(lease)
            return self.handle

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        handle = await self._ensure_handle()
        call = ToolCall(
            id=idempotency_key,
            session_id=getattr(self.spec, "thread_id", ""),
            turn_id="",
            name=tool,
            input=input,
            idempotency_key=idempotency_key,
            mutating=tool in {"write", "edit", "bash"},
        )
        result = await self.provider.execute(handle, call)
        return {**result.content, "is_error": result.is_error}

    async def cancel(self, idempotency_key: str) -> bool:
        if self.handle is None:
            return False
        return await self.provider.cancel(self.handle, idempotency_key)

    async def close(self) -> None:
        async with self.lock:
            if self.handle is not None:
                await self.provider.destroy(self.handle)
                self.handle = None
