from datetime import datetime, timezone
from agui_harness.domain import ApprovalDecision, InterruptStatus, Run, RunKind, RunStatus
from agui_harness.errors import HarnessError


class ApprovalService:
    def __init__(self, store, runs, execution, credentials):
        self.store = store
        self.runs = runs
        self.execution = execution
        self.credentials = credentials

    async def _cleanup_session(self, thread_id: str) -> None:
        """Shared cleanup for session/lease."""
        if thread_id in self.runs.execution_for:
            session = self.runs.execution_for[thread_id]
            await self.execution.close(session)
            if session.spec and session.spec.lease:
                await self.credentials.revoke(session.spec.lease)
            del self.runs.execution_for[thread_id]
            self.runs.execution_origin.pop(thread_id, None)

    async def start_resume(self, user_id: str, request: dict, request_hash: str) -> Run:
        thread_id = request["threadId"]
        run_id = request["runId"]

        # 1. Check existing runId first
        existing_run = await self.store.get_run(run_id)
        if existing_run is not None:
            # Identical request - return stored run without re-executing
            return await self.store.create_run(run_id, thread_id, RunKind.RESUME, request_hash)

        # 2. Get all interrupts for the thread
        open_interrupts = await self.store.open_interrupts(thread_id)
        all_interrupts = await self.store.get_interrupts(thread_id)

        # 3. Parse decisions early so we can check conflicts even if there are no open interrupts
        decisions = request.get("resume", [])
        provided_interrupt_ids = {d["interrupt_id"] for d in decisions}

        # 4. Check for conflicting decisions on already-resolved interrupts FIRST
        non_open_interrupts = [i for i in all_interrupts if i.status != InterruptStatus.OPEN]
        for interrupt in non_open_interrupts:
            if interrupt.id in provided_interrupt_ids:
                # Find the decision for this interrupt
                decision = next(d for d in decisions if d["interrupt_id"] == interrupt.id)
                # Check if this matches what was already decided
                if interrupt.status == InterruptStatus.RESOLVED:
                    # Verify approved status matches
                    approved = decision.get("payload", {}).get("approved")
                    if interrupt.response and interrupt.response.get("approved") != approved:
                        raise HarnessError("INTERRUPT_CONFLICT", "conflicting decision for already-resolved interrupt", 409)
                elif interrupt.status == InterruptStatus.CANCELLED:
                    # Verify we're not trying to resolve a cancelled interrupt
                    raise HarnessError("INTERRUPT_CONFLICT", "interrupt already cancelled", 409)
                elif interrupt.status == InterruptStatus.EXPIRED:
                    raise HarnessError("INTERRUPT_EXPIRED", "interrupt already expired", 409)
                elif interrupt.status == InterruptStatus.INVALIDATED:
                    raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)

        # 5. Now check if we have open interrupts to process
        has_session = thread_id in self.runs.execution_for
        has_invalidated = any(i.status == InterruptStatus.INVALIDATED for i in all_interrupts)

        if not open_interrupts:
            if has_session or has_invalidated:
                raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)
            raise HarnessError("INVALID_RESUME", "no open interrupts", 409)

        # 6. Check for expired interrupts
        now = datetime.now(timezone.utc)
        expired_interrupts = [i for i in open_interrupts if i.expires_at <= now]
        if expired_interrupts:
            raise HarnessError("INTERRUPT_EXPIRED", "one or more interrupts have expired", 409)

        # 7. Check if all open interrupts are being resolved
        expected_interrupt_ids = {i.id for i in open_interrupts}
        if provided_interrupt_ids != expected_interrupt_ids or len(decisions) != len(expected_interrupt_ids):
            raise HarnessError("INVALID_RESUME", "resume must resolve exactly all open interrupts", 409)

        # 8. Validate each decision envelope
        for decision in decisions:
            status = decision.get("status")
            if status not in ["resolved", "cancelled"]:
                raise HarnessError("INVALID_RESUME", "status must be resolved or cancelled", 409)

            if status == "resolved":
                payload = decision.get("payload", {})
                if "approved" not in payload or not isinstance(payload["approved"], bool):
                    raise HarnessError("INVALID_RESUME", "resolved requires boolean approved value", 409)
            elif status == "cancelled":
                if "payload" in decision and decision["payload"]:
                    raise HarnessError("INVALID_RESUME", "cancelled must not carry decision payload", 409)

        # 9. Check execution state
        if thread_id not in self.runs.execution_for:
            raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)

        # 8. Create and schedule resume run
        run = await self.store.create_run(run_id, thread_id, RunKind.RESUME, request_hash)
        session = self.runs.execution_for[thread_id]

        domain_decisions = []
        for decision in decisions:
            status = decision["status"]
            domain_status = InterruptStatus.RESOLVED if status == "resolved" else InterruptStatus.CANCELLED
            domain_decisions.append(
                ApprovalDecision(
                    interrupt_id=decision["interrupt_id"],
                    status=status,
                    approved=decision.get("payload", {}).get("approved"),
                    message=decision.get("payload", {}).get("message"),
                )
            )
            await self.store.resolve_interrupt(
                decision["interrupt_id"],
                run.id,
                domain_status,
                decision.get("payload"),
            )

        self.runs.schedule_resume(run, session, domain_decisions, self.runs.execution_origin[thread_id])
        return run

    async def cancel(self, user_id: str, thread_id: str, run_id: str | None = None) -> None:
        """
        Cancel a run or thread. If run_id is provided, cancel only that run's active work
        and open interrupts. Preserve later resume history.
        """
        thread = await self.store.get_thread(thread_id)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "not your thread", 403)

        if run_id is None:
            # Legacy behavior - cancel entire thread (for backward compatibility)
            open_interrupts = await self.store.open_interrupts(thread_id)

            if thread_id in self.runs.execution_for:
                session = self.runs.execution_for[thread_id]
                await self.execution.cancel_run(session, None)

            for interrupt in open_interrupts:
                await self.store.resolve_interrupt(
                    interrupt.id,
                    interrupt.origin_run_id,
                    InterruptStatus.CANCELLED,
                    {},
                )
                await self.store.set_run_status(interrupt.origin_run_id, RunStatus.CANCELLED)

            await self._cleanup_session(thread_id)
        else:
            # Cancel only the specified run
            run = await self.store.get_run(run_id)
            if run is None:
                raise HarnessError("NOT_FOUND", "run not found", 404)
            if run.thread_id != thread_id:
                raise HarnessError("FORBIDDEN", "run does not belong to thread", 403)

            # Get only interrupts for this specific run
            all_interrupts = await self.store.get_interrupts(thread_id)
            run_interrupts = [i for i in all_interrupts if i.origin_run_id == run_id]
            open_run_interrupts = [i for i in run_interrupts if i.status == InterruptStatus.OPEN]

            # Check if this run has an active session and if we should clean it up
            has_other_active_work = False
            if thread_id in self.runs.execution_for:
                # Check if there are other open interrupts for different runs
                all_open_interrupts = await self.store.open_interrupts(thread_id)
                has_other_active_work = any(
                    i.origin_run_id != run_id for i in all_open_interrupts
                )

                if not has_other_active_work:
                    # No other active work - cancel the execution
                    session = self.runs.execution_for[thread_id]
                    await self.execution.cancel_run(session, run_id)

            # Cancel only this run's interrupts
            for interrupt in open_run_interrupts:
                await self.store.resolve_interrupt(
                    interrupt.id,
                    run_id,
                    InterruptStatus.CANCELLED,
                    {},
                )

            # Set this run's status to CANCELLED
            await self.store.set_run_status(run_id, RunStatus.CANCELLED)

            # Only clean up the session if there's no other active work
            if thread_id in self.runs.execution_for and not has_other_active_work:
                await self._cleanup_session(thread_id)

    async def expire_due(self, now: datetime) -> list:
        # Convert to naive UTC for store
        naive_now = now.replace(tzinfo=None) if now.tzinfo else now
        expired = await self.store.expire_open_interrupts(naive_now)

        threads_to_clean = {i.thread_id for i in expired}
        for thread_id in threads_to_clean:
            await self._cleanup_session(thread_id)

        return expired
