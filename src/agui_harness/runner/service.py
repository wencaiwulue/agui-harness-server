"""Session Runner service."""
from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path

from agui_harness.domain import ApprovalDecision, EngineEvent, StartRunCommand


class RunnerService:
    """Service that manages the runner driver and event streams."""

    def __init__(self, driver, spec=None):
        """Initialize with driver and optional spec."""
        self.driver = driver
        self.spec = spec
        self.paused_runs: set[str] = set()

    async def start(self, command: StartRunCommand) -> AsyncIterator[EngineEvent]:
        """Start a run with the given command."""
        spec = replace(self.spec, native_session_ref=command.native_session_ref) if self.spec is not None else command
        if self.spec is not None:
            Path(self.spec.workspace_path).mkdir(parents=True, exist_ok=True)
            Path(self.spec.home_path, ".codex").mkdir(parents=True, exist_ok=True)
        await self.driver.start_session(spec)
        async for event in self.driver.start_turn(command):
            if event.kind == "approval_requested":
                self.paused_runs.add(command.run_id)
            yield event

    async def resolve(self, run_id: str, decisions) -> AsyncIterator[EngineEvent]:
        """Resolve an approval decision - assumes run is paused."""
        try:
            domain_decisions = [
                decision if isinstance(decision, ApprovalDecision) else ApprovalDecision(
                    interrupt_id=decision["interrupt_id"],
                    status=decision["status"],
                    approved=decision.get("approved"),
                    message=decision.get("message"),
                )
                for decision in decisions
            ]
            terminal = False
            async for event in self.driver.resolve_approval(run_id, domain_decisions):
                if event.kind == "approval_requested":
                    self.paused_runs.add(run_id)
                yield event
                if event.kind in ("completed", "error", "cancelled"):
                    terminal = True
            if terminal:
                self.paused_runs.discard(run_id)
        except Exception:
            self.paused_runs.discard(run_id)
            raise

    async def cancel(self, run_id: str) -> None:
        """Cancel a run - clears paused state."""
        await self.driver.cancel(run_id)
        self.paused_runs.discard(run_id)
