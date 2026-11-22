from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime, timedelta

from agui_harness.domain import ExecutionSessionStatus, Run, RunStatus

logger = logging.getLogger(__name__)


class RecoveryService:
    def __init__(self, store, execution, credentials, settings):
        self.store = store
        self.execution = execution
        self.credentials = credentials
        self.settings = settings
        self._approval_expiry_task = None
        self._execution_deadline_task = None
        self._running = False

    async def reconcile(self, skip: bool = False):
        """Reconcile the system state after a restart.

        Args:
            skip: If True, skip the full reconciliation (for always-on mode)
        """
        if skip:
            # In always-on mode, don't mark everything as EXECUTION_LOST
            # Orphan handling will happen per-event when needed
            return

        # Mark QUEUED and RUNNING runs as FAILED with EXECUTION_LOST
        for run in await self.store.runs_in_status([RunStatus.QUEUED, RunStatus.RUNNING]):
            # Never mark INTERRUPTED as SUCCEEDED (run is already QUEUED/RUNNING here)
            await self.store.set_run_status(run.id, RunStatus.FAILED, "EXECUTION_LOST")
            await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "EXECUTION_LOST", "message": "execution was lost during control-plane restart"})

        # Invalidate all open interrupts
        await self.store.invalidate_all_open_interrupts()

        # Best-effort close active execution sessions
        for session in await self.store.active_execution_sessions():
            try:
                if self.execution:
                    await self.execution.close(session)
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Failed to close execution session {session.id}: {type(e).__name__}")
            finally:
                try:
                    await self.store.complete_execution_session(session.id, ExecutionSessionStatus.FAILED)
                except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                    logger.warning(f"Failed to mark execution session {session.id} complete: {type(e).__name__}")

        # Revoke active leases
        for lease in await self.store.active_leases():
            try:
                await self.credentials.revoke(lease)
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Failed to revoke lease {lease.provider_ref}: {type(e).__name__}")
            finally:
                try:
                    await self.store.revoke_lease(lease.provider_ref)
                except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                    logger.warning(f"Failed to mark lease {lease.provider_ref} revoked: {type(e).__name__}")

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
            with contextlib.suppress(asyncio.CancelledError):
                await task

        self._approval_expiry_task = None
        self._execution_deadline_task = None

    async def _approval_expiry_loop(self):
        """Background loop that expires approvals periodically."""
        while self._running:
            try:
                now = datetime.now(UTC)
                await self.store.expire_open_interrupts(now)
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Error in approval expiry loop: {type(e).__name__}")
            await asyncio.sleep(60)  # Check every minute

    async def _execution_deadline_loop(self):
        """Background loop that enforces execution deadlines."""
        while self._running:
            try:
                await self._enforce_execution_deadlines()
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Error in execution deadline loop: {type(e).__name__}")
            await asyncio.sleep(self.settings.execution_deadline_check_interval_seconds)

    async def _enforce_execution_deadlines(self):
        """Check active runs and enforce execution deadlines."""
        now = datetime.now(UTC)
        timeout = timedelta(seconds=self.settings.run_timeout_seconds)

        for run in await self.store.runs_in_status([RunStatus.RUNNING]):
            if run.started_at is None:
                continue

            # Make sure started_at is timezone-aware
            started_at = run.started_at
            if started_at.tzinfo is None:
                started_at = started_at.replace(tzinfo=UTC)

            if now - started_at > timeout:
                await self._handle_run_timeout(run)

    async def _handle_run_timeout(self, run: Run):
        """Handle a run that has exceeded its execution deadline."""
        # Find and close active execution sessions ONLY for this run's thread
        sessions = await self.store.active_execution_sessions_for_thread(run.thread_id)
        for session in sessions:
            try:
                if self.execution:
                    await self.execution.close(session)
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Failed to close session {session.id} for run {run.id}: {type(e).__name__}")
            finally:
                try:
                    await self.store.complete_execution_session(session.id, ExecutionSessionStatus.FAILED)
                except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                    logger.warning(f"Failed to mark session {session.id} complete: {type(e).__name__}")

        # Revoke active leases associated with this thread
        for lease in await self.store.active_leases_for_thread(run.thread_id):
            try:
                await self.credentials.revoke(lease)
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                logger.warning(f"Failed to revoke lease for run {run.id}: {type(e).__name__}")
            finally:
                try:
                    await self.store.revoke_lease(lease.provider_ref)
                except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                    logger.warning(f"Failed to mark lease revoked for run {run.id}: {type(e).__name__}")

        # Mark run as failed with timeout error
        await self.store.set_run_status(run.id, RunStatus.FAILED, "EXECUTION_TIMEOUT")
        await self.store.append_event(run, "RUN_ERROR", {"type": "RUN_ERROR", "code": "EXECUTION_TIMEOUT", "message": "execution exceeded maximum allowed duration"})
