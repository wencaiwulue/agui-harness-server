from __future__ import annotations
from typing import Protocol, AsyncIterator
from agui_harness.domain import (
    Capability,
    SessionSpec,
    ExecutionSession,
    StartRunCommand,
    ApprovalDecision,
    EngineEvent,
)


class ExecutionBackend(Protocol):
    def capabilities(self) -> set[Capability]: ...

    async def ensure_session(self, spec: SessionSpec) -> ExecutionSession: ...

    async def start_run(self, session: ExecutionSession, command: StartRunCommand) -> AsyncIterator[EngineEvent]: ...

    async def resume_run(self, session: ExecutionSession, run_id: str, decisions: list[ApprovalDecision]) -> AsyncIterator[EngineEvent]: ...

    async def cancel_run(self, session: ExecutionSession, run_id: str) -> None: ...

    async def close(self, session: ExecutionSession) -> None: ...
