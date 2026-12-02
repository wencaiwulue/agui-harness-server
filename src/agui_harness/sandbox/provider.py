from types import SimpleNamespace
from typing import Any

from agui_harness.domain import SandboxHandle, ToolCall, ToolResult, WorkspaceLease
from agui_harness.harness.http_sandbox import HttpSandbox


class ProviderAdapter:
    """Normalize the current provider port and the legacy session adapter."""

    def __init__(self, provider, *, transport=None) -> None:
        self.provider = provider
        self.transport = transport
        self.legacy_sessions: dict[str, Any] = {}
        self.destroyed: set[str] = set()

    async def provision(self, lease: WorkspaceLease) -> SandboxHandle:
        if hasattr(self.provider, "provision"):
            return await self.provider.provision(lease)
        spec = SimpleNamespace(
            thread_id=lease.workspace_id,
            user_id=lease.user_id,
            workspace_path=lease.workspace_path,
            home_path="/home/harness",
            pvc_name=lease.pvc_name,
            model=None,
            generation=str(lease.generation),
            execution_token=lease.execution_token,
            lease=SimpleNamespace(provider_ref=lease.workspace_id),
        )
        session = await self.provider.ensure_session(spec)
        handle = SandboxHandle(
            getattr(session, "backend_ref", f"sandbox-{id(session)}"),
            session.runner_url,
            session.runner_token or "",
            lease,
        )
        self.legacy_sessions[handle.id] = session
        return handle

    async def execute(self, handle: SandboxHandle, call: ToolCall) -> ToolResult:
        if hasattr(self.provider, "execute"):
            return await self.provider.execute(handle, call)
        sandbox = HttpSandbox(
            handle.endpoint,
            token=handle.token,
            lease=handle.workspace_lease.workspace_id,
            generation=str(handle.workspace_lease.generation),
            execution_token=handle.workspace_lease.execution_token,
            transport=self.transport,
        )
        try:
            result = await sandbox.execute(call.name, call.input, call.idempotency_key)
            return ToolResult(result, result.get("is_error", False))
        finally:
            await sandbox.close()

    async def cancel(self, handle: SandboxHandle, idempotency_key: str) -> bool:
        if hasattr(self.provider, "cancel"):
            await self.provider.cancel(handle)
            return True
        sandbox = HttpSandbox(
            handle.endpoint,
            token=handle.token,
            lease=handle.workspace_lease.workspace_id,
            generation=str(handle.workspace_lease.generation),
            execution_token=handle.workspace_lease.execution_token,
            transport=self.transport,
        )
        try:
            return await sandbox.cancel(idempotency_key)
        finally:
            await sandbox.close()

    async def destroy(self, handle: SandboxHandle) -> None:
        if handle.id in self.destroyed:
            return
        if hasattr(self.provider, "destroy"):
            await self.provider.destroy(handle)
        else:
            await self.provider.close(self.legacy_sessions[handle.id])
        self.destroyed.add(handle.id)
