from __future__ import annotations
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Any
from agui_harness.domain import RunStatus, ExecutionSessionStatus, CredentialLease, Run


class RecoveryService:
    def __init__(self, store, execution, credentials, settings):
        self.store = store
        self.execution = execution
        self.credentials = credentials
        self.settings = settings
        self._approval_expiry_task = None
        self._execution_deadline_task = None
        self._running = False
        self._execution_deadline_interval = 60  # 1 minute default, configurable for tests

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

        # Revoke active leases
        for lease in await self.store.active_leases():
            try:
                await self.credentials.revoke(lease)
            except Exception:
                # Continue revoking other leases even if one fails
                pass
            finally:
                await self.store.revoke_lease(lease.provider_ref)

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

        tasks = []
        if self._approval_expiry_task:
            self._approval_expiry_task.cancel()
            tasks.append(self._approval_expiry_task)
        if self._execution_deadline_task:
            self._execution_deadline_task.cancel()
            tasks.append(self._execution_deadline_task)

        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass

        self._approval_expiry_task = None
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
                await self._enforce_execution_deadlines()
            except Exception:
                # Log but continue running
                pass
            await asyncio.sleep(self._execution_deadline_interval)

    async def _enforce_execution_deadlines(self):
        """Check active runs and enforce execution deadlines."""
        now = datetime.now(timezone.utc)
        timeout = timedelta(seconds=self.settings.run_timeout_seconds)

        for run in await self.store.runs_in_status([RunStatus.RUNNING]):
            if run.started_at is None:
                continue

            # Make sure started_at is timezone-aware
            started_at = run.started_at
            if started_at.tzinfo is None:
                started_at = started_at.replace(tzinfo=timezone.utc)

            if now - started_at > timeout:
                await self._handle_run_timeout(run)

    async def _handle_run_timeout(self, run: Run):
        """Handle a run that has exceeded its execution deadline."""
        # Find and close active execution sessions for this run's thread
        sessions = await self.store.active_execution_sessions()
        for session in sessions:
            if session.spec.thread_id == run.thread_id:
                try:
                    if self.execution:
                        await self.execution.close(session)
                except Exception:
                    pass
                finally:
                    await self.store.complete_execution_session(session.id, ExecutionSessionStatus.FAILED)

        # Revoke active leases
        for lease in await self.store.active_leases():
            try:
                await self.credentials.revoke(lease)
            except Exception:
                pass
            finally:
                await self.store.revoke_lease(lease.provider_ref)

        # Mark run as failed with timeout error
        await self.store.set_run_status(run.id, RunStatus.FAILED, "EXECUTION_TIMEOUT")
        await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "EXECUTION_TIMEOUT", "message": "execution exceeded maximum allowed duration"})
