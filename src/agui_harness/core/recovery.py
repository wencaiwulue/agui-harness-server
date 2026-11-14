from __future__ import annotations
import asyncio
from datetime import datetime, timezone
from typing import Any
from agui_harness.domain import RunStatus, ExecutionSessionStatus, CredentialLease


class RecoveryService:
    def __init__(self, store, execution, credentials):
        self.store = store
        self.execution = execution
        self.credentials = credentials
        self._approval_expiry_task = None
        self._execution_deadline_task = None
        self._running = False

    async def reconcile(self):
        """Reconcile the system state after a restart."""
        # Mark QUEUED and RUNNING runs as FAILED with EXECUTION_LOST
        for run in await self.store.runs_in_status([RunStatus.QUEUED, RunStatus.RUNNING]):
            await self.store.set_run_status(run.id, RunStatus.FAILED, "EXECUTION_LOST")
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "EXECUTION_LOST", "message": "execution was lost during control-plane restart"})

        # Invalidate all open interrupts
        await self.store.invalidate_all_open_interrupts()

        # Best-effort close active execution sessions
        for session in await self.store.active_execution_sessions():
            try:
                if self.execution:
                    await self.execution.close(session)
            except Exception:
                # Continue closing other sessions even if one fails
                pass
            finally:
                await self.store.complete_execution_session(session.id, ExecutionSessionStatus.FAILED)

        # Revoke active leases - we just mark them as revoked in the store
        # since we don't have the full lease objects to pass to the broker
        for lease_id in await self.store.active_leases():
            await self.store.revoke_lease(lease_id)

    async def start_background_tasks(self):
        """Start the background maintenance tasks."""
        if self._running:
            return

        self._running = True
        self._approval_expiry_task = asyncio.create_task(self._approval_expiry_loop())
        self._execution_deadline_task = asyncio.create_task(self._execution_deadline_loop())

    async def stop_background_tasks(self):
        """Stop and await the background maintenance tasks."""
        self._running = False

        if self._approval_expiry_task:
            self._approval_expiry_task.cancel()
            try:
                await self._approval_expiry_task
            except asyncio.CancelledError:
                pass
            self._approval_expiry_task = None

        if self._execution_deadline_task:
            self._execution_deadline_task.cancel()
            try:
                await self._execution_deadline_task
            except asyncio.CancelledError:
                pass
            self._execution_deadline_task = None

    async def _approval_expiry_loop(self):
        """Background loop that expires approvals periodically."""
        while self._running:
            try:
                now = datetime.now(timezone.utc)
                await self.store.expire_open_interrupts(now)
            except Exception:
                # Log but continue running
                pass
            await asyncio.sleep(60)  # Check every minute

    async def _execution_deadline_loop(self):
        """Background loop that enforces execution deadlines."""
        while self._running:
            try:
                # TODO: Implement execution deadline enforcement
                # This would involve tracking when runs started and marking them as failed if they exceed a deadline
                pass
            except Exception:
                # Log but continue running
                pass
            await asyncio.sleep(300)  # Check every 5 minutes
