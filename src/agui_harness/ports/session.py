from typing import Protocol

from agui_harness.domain import (
    ApprovalDecision,
    RecoveryBoundary,
    Run,
    RunKind,
    ToolCall,
    ToolCallRecord,
    ToolResult,
)


class SessionStore(Protocol):
    async def begin_turn(self, run_id: str, thread_id: str, kind: RunKind, request_hash: str) -> Run: ...

    async def allocate_execution_token(self, run_id: str) -> str: ...

    async def assert_current_execution(self, run_id: str, execution_token: str) -> None: ...

    async def read_recovery_boundary(self, thread_id: str) -> RecoveryBoundary: ...

    async def get_tool_call(self, session_id: str, call_id: str) -> ToolCallRecord | None: ...

    async def begin_tool_execution(self, call: ToolCall, execution_token: str) -> ToolResult | None: ...

    async def commit_tool_result(self, call: ToolCall, result: ToolResult, execution_token: str) -> None: ...

    async def mark_tool_unknown(self, call: ToolCall, execution_token: str) -> None: ...

    async def request_approval(
        self,
        run_id: str,
        native_session_ref: str,
        tool_call_id: str,
        tool_name: str,
        tool_input: dict,
        mutating: bool,
        interrupt_id: str,
        execution_token: str,
        public_events: list[dict],
        ttl_seconds: int = 900,
    ) -> None: ...

    async def resolve_interrupts_and_create_turn(
        self,
        thread_id: str,
        run_id: str,
        kind: RunKind,
        request_hash: str,
        execution_token: str,
        decisions: list[ApprovalDecision],
    ) -> Run: ...
