from agui_harness.domain import SandboxHandle, ToolCall, ToolResult, WorkspaceLease
from agui_harness.errors import HarnessError
from agui_harness.ports.sandbox import SandboxProvider
from agui_harness.ports.session import SessionStore


class ToolExecutor:
    def __init__(self, store: SessionStore, provider: SandboxProvider) -> None:
        self.store = store
        self.provider = provider

    async def execute(self, call: ToolCall, lease: WorkspaceLease, handle: SandboxHandle) -> ToolResult:
        existing = await self.store.get_tool_call(call.session_id, call.id)
        if existing is not None and existing.status == "SUCCEEDED":
            if existing.result is None:
                raise HarnessError("EXECUTION_UNKNOWN", "committed tool result is unavailable", 409)
            return existing.result
        await self.store.begin_tool_execution(call, lease.execution_token)
        try:
            result = await self.provider.execute(handle, call)
        except Exception as error:
            if call.mutating:
                await self.store.mark_tool_unknown(call, lease.execution_token)
                raise HarnessError("EXECUTION_UNKNOWN", "tool outcome is unknown", 409) from error
            raise HarnessError("SANDBOX_UNAVAILABLE", "read-only tool failed safely", 503) from error
        try:
            await self.store.commit_tool_result(call, result, lease.execution_token)
        except Exception as error:
            await self.store.mark_tool_unknown(call, lease.execution_token)
            raise HarnessError("EXECUTION_UNKNOWN", "tool result commit is unavailable", 409) from error
        return result
