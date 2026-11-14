from datetime import datetime
from agui_harness.domain import ApprovalDecision, InterruptStatus, Run, RunKind, RunStatus
from agui_harness.errors import HarnessError


class ApprovalService:
    def __init__(self, store, runs, execution, credentials):
        self.store = store
        self.runs = runs
        self.execution = execution
        self.credentials = credentials

    async def start_resume(self, user_id: str, request: dict, request_hash: str) -> Run:
        thread_id = request["threadId"]

        # Get open interrupts
        open_items = await self.store.open_interrupts(thread_id)

        if not open_items:
            # Check if we have an execution session but no open interrupts: this means interrupts were invalidated (crash)
            if thread_id in self.runs.execution_for:
                raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)
            raise HarnessError("INVALID_RESUME", "no open interrupts", 409)

        # Check the decisions first - this allows partial resume test to fail with correct code
        decisions = request.get("resume", [])
        expected = {item.id for item in open_items}
        provided = {item["interruptId"] for item in decisions}
        if provided != expected or len(decisions) != len(expected):
            raise HarnessError("INVALID_RESUME", "resume must resolve every open interrupt", 409)

        # Now check that we have the session in memory
        if thread_id not in self.runs.execution_for:
            raise HarnessError("EXECUTION_UNKNOWN", "execution state unknown after crash", 409)

        run = await self.store.create_run(request["runId"], thread_id, RunKind.RESUME, request_hash)
        session = self.runs.execution_for[thread_id]
        domain_decisions = [
            ApprovalDecision(
                item["interruptId"],
                item["status"],
                item.get("payload", {}).get("approved"),
                item.get("payload", {}).get("message"),
            )
            for item in decisions
        ]
        for decision in domain_decisions:
            await self.store.resolve_interrupt(
                decision.interrupt_id,
                run.id,
                InterruptStatus.RESOLVED,
                {"approved": decision.approved, "message": decision.message},
            )
        self.runs.schedule_resume(run, session, domain_decisions)
        return run

    async def cancel(self, user_id: str, thread_id: str) -> None:
        # Get the thread to verify ownership
        thread = await self.store.get_thread(thread_id)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "not your thread", 403)

        # Get all open interrupts
        open_interrupts = await self.store.open_interrupts(thread_id)

        for interrupt in open_interrupts:
            # Mark interrupt as cancelled
            await self.store.resolve_interrupt(
                interrupt.id,
                interrupt.origin_run_id,
                InterruptStatus.CANCELLED,
                {},
            )
            # Mark the origin run as cancelled
            await self.store.set_run_status(interrupt.origin_run_id, RunStatus.CANCELLED)

        # Clean up session
        if thread_id in self.runs.execution_for:
            session = self.runs.execution_for[thread_id]
            await self.execution.close(session)
            # Revoke lease if we have it
            if session.spec and session.spec.lease:
                await self.credentials.revoke(session.spec.lease)
            del self.runs.execution_for[thread_id]

    async def expire_due(self, now: datetime) -> list:
        # Let the store handle expiration
        expired = await self.store.expire_open_interrupts(now)

        for interrupt in expired:
            # Mark the origin run as cancelled
            await self.store.set_run_status(interrupt.origin_run_id, RunStatus.CANCELLED)

            # Clean up session if it exists
            thread_id = interrupt.thread_id
            if thread_id in self.runs.execution_for:
                session = self.runs.execution_for[thread_id]
                await self.execution.close(session)
                # Revoke lease if we have it
                if session.spec and session.spec.lease:
                    await self.credentials.revoke(session.spec.lease)
                del self.runs.execution_for[thread_id]

        return expired
