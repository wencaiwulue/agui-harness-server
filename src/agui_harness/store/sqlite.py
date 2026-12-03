from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from agui_harness.domain import (
    ApprovalDecision,
    CredentialLease,
    Engine,
    ExecutionSession,
    ExecutionSessionStatus,
    InterruptRecord,
    InterruptStatus,
    RecoveryBoundary,
    Run,
    RunKind,
    RunStatus,
    SessionSpec,
    StoredEvent,
    Thread,
    ToolCall,
    ToolCallRecord,
    ToolResult,
    WorkspaceLease,
)
from agui_harness.errors import HarnessError
from agui_harness.ports.store import StateStore

# Import inbox models to ensure they're registered with Base.metadata
from agui_harness.store.fencing import FencedExecutionError, get_fencing_context
from agui_harness.store.inbox_models import InboxEventRow
from agui_harness.store.models import (
    Base,
    CredentialLeaseRow,
    EventRow,
    ExecutionSessionRow,
    InterruptRow,
    RunRow,
    ThreadRow,
    ToolCallRow,
    WorkspaceLeaseRow,
)


def _interrupt_row_to_record(row: InterruptRow) -> InterruptRecord:
    # expires_at is not nullable in the model
    expires_at = row.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    return InterruptRecord(
        id=row.id,
        thread_id=row.thread_id,
        origin_run_id=row.origin_run_id,
        tool_call_id=row.tool_call_id,
        engine_ref=row.engine_ref,
        request=row.request_json,
        response=row.response_json,
        status=row.status,
        expires_at=expires_at,
        resolution_run_id=row.resolution_run_id,
    )


def _run_from_row(row: RunRow) -> Run:
    started_at = row.started_at
    if started_at is not None and started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=UTC)
    return Run(
        id=row.id,
        thread_id=row.thread_id,
        status=row.status,
        request_hash=row.request_hash,
        error_code=row.error_code,
        started_at=started_at,
        generation=row.generation,
        execution_token=row.execution_token,
        native_session_ref=row.native_session_ref,
        kind=row.kind,
    )


def _tool_call_from_row(row: ToolCallRow) -> ToolCallRecord:
    call = ToolCall(
        id=row.id,
        session_id=row.session_id,
        turn_id=row.turn_id,
        name=row.name,
        input=row.input_json,
        idempotency_key=row.idempotency_key,
        mutating=row.mutating,
    )
    result = None
    if row.result_json is not None:
        result = ToolResult(row.result_json["content"], row.result_json.get("is_error", False))
    return ToolCallRecord(call, row.status, result, row.generation, row.execution_token)


class SQLiteStore(StateStore):
    def __init__(self, url: str):
        self.engine = create_async_engine(url)
        self.url = url

    async def _verify_fencing(self) -> None:
        """Verify fencing before allowing writes.

        If we have a fencing context with an event_id and workflow_run_id,
        verify that the event exists and either:
        1. Has no workflow_run_id yet, OR
        2. Has a workflow_run_id equal to the current token

        Raises:
            FencedExecutionError: If the event is owned by another workflow
        """
        event_id, workflow_run_id = get_fencing_context()

        # Legacy context (None, None) is unrestricted
        if event_id is None and workflow_run_id is None:
            return

        # If we have an event_id but no workflow_run_id, that's odd but allow
        if event_id is None:
            return

        # Look up the event in the database
        async with AsyncSession(self.engine) as session:
            row = await session.get(InboxEventRow, event_id)

            # If event doesn't exist, allow (might be pre-inbox mode)
            if row is None:
                return

            # If event has no workflow_run_id yet, allow (we're claiming it)
            if row.workflow_run_id is None:
                return

            # If event has our workflow_run_id, allow
            if row.workflow_run_id == workflow_run_id:
                return

            # Otherwise, blocked by another workflow
            raise FencedExecutionError(
                f"Event {event_id} owned by workflow {row.workflow_run_id}, not {workflow_run_id}"
            )

    async def migrate(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(lambda c: c.execute(text("PRAGMA journal_mode=WAL")))

            # First create all tables - this is idempotent
            await conn.run_sync(Base.metadata.create_all)

            # Now check if workflow_run_id column exists on inbox_events (for upgrades from old versions)
            dialect = self.engine.dialect.name
            if dialect == "sqlite":
                result = await conn.execute(text("PRAGMA table_info(inbox_events)"))
                columns = [row[1] for row in result]
                if "workflow_run_id" not in columns:
                    await conn.execute(text("ALTER TABLE inbox_events ADD COLUMN workflow_run_id TEXT"))
                    await conn.execute(text("CREATE INDEX IF NOT EXISTS ix_inbox_events_workflow_run_id ON inbox_events(workflow_run_id)"))
            elif dialect == "postgresql":
                result = await conn.execute(text("""
                    SELECT column_name FROM information_schema.columns
                    WHERE table_name = 'inbox_events' AND column_name = 'workflow_run_id'
                """))
                if not result.fetchone():
                    await conn.execute(text("ALTER TABLE inbox_events ADD COLUMN workflow_run_id TEXT"))
                    await conn.execute(text("CREATE INDEX IF NOT EXISTS ix_inbox_events_workflow_run_id ON inbox_events(workflow_run_id)"))

    async def close(self) -> None:
        await self.engine.dispose()

    async def create_thread(
        self, thread_id: str, user_id: str, workspace_id: str, engine: Engine, model: str | None
    ) -> Thread:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = ThreadRow(
                id=thread_id,
                user_id=user_id,
                workspace_id=workspace_id,
                engine=engine,
                model=model,
            )
            session.add(row)
            return Thread(row.id, row.user_id, row.workspace_id, row.engine, row.model)

    async def get_thread(self, thread_id: str) -> Thread | None:
        async with AsyncSession(self.engine) as session:
            row = await session.get(ThreadRow, thread_id)
            if row is None:
                return None
            return Thread(row.id, row.user_id, row.workspace_id, row.engine, row.model)

    async def create_run(
        self, run_id: str, thread_id: str, kind: RunKind, request_hash: str
    ) -> Run:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            existing = await session.get(RunRow, run_id)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise HarnessError("RUN_ID_CONFLICT", "Run ID already exists", 409)
                return _run_from_row(existing)
            row = RunRow(
                id=run_id,
                thread_id=thread_id,
                kind=kind,
                status=RunStatus.QUEUED,
                request_hash=request_hash,
            )
            session.add(row)
            await session.flush()
            await session.refresh(row)
            return _run_from_row(row)

    async def begin_turn(self, run_id: str, thread_id: str, kind: RunKind, request_hash: str) -> Run:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            existing = await session.get(RunRow, run_id)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise HarnessError("RUN_ID_CONFLICT", "Run ID already exists", 409)
                return _run_from_row(existing)
            previous = await session.scalar(
                select(RunRow)
                .where(RunRow.thread_id == thread_id)
                .order_by(RunRow.created_at.desc(), RunRow.id.desc())
                .limit(1)
            )
            row = RunRow(
                id=run_id,
                thread_id=thread_id,
                kind=kind,
                status=RunStatus.QUEUED,
                request_hash=request_hash,
                generation=(previous.generation + 1) if previous is not None else 1,
                native_session_ref=previous.native_session_ref if previous is not None else None,
            )
            session.add(row)
            await session.flush()
            await session.refresh(row)
            return _run_from_row(row)

    async def allocate_execution_token(self, run_id: str) -> str:
        token = uuid.uuid4().hex
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(RunRow, run_id)
            if row is None:
                raise HarnessError("NOT_FOUND", "Run not found", 404)
            row.execution_token = token
        return token

    async def assert_current_execution(self, run_id: str, execution_token: str) -> None:
        async with AsyncSession(self.engine) as session:
            current = await session.scalar(
                select(RunRow.execution_token).where(RunRow.id == run_id)
            )
            if current is None or current != execution_token:
                raise HarnessError("FENCED", "stale execution", 409)

    async def read_recovery_boundary(self, thread_id: str) -> RecoveryBoundary:
        async with AsyncSession(self.engine) as session:
            row = await session.scalar(
                select(RunRow)
                .where(RunRow.thread_id == thread_id)
                .order_by(RunRow.created_at.desc(), RunRow.id.desc())
                .limit(1)
            )
            if row is None:
                raise HarnessError("NOT_FOUND", "No recovery boundary exists", 404)
            return RecoveryBoundary(row.id, row.generation, row.execution_token, row.native_session_ref)

    async def get_run(self, run_id: str) -> Run | None:
        async with AsyncSession(self.engine) as session:
            row = await session.get(RunRow, run_id)
            if row is None:
                return None
            return _run_from_row(row)

    async def set_run_status(
        self,
        run_id: str,
        status: RunStatus,
        error_code: str | None = None,
        *,
        preserve_cancelled: bool = False,
    ) -> Run:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(RunRow, run_id)
            if row is None:
                raise HarnessError("NOT_FOUND", "Run not found", 404)
            if preserve_cancelled:
                values: dict[str, Any] = {"status": status, "error_code": error_code}
                if status == RunStatus.RUNNING and row.started_at is None:
                    values["started_at"] = func.now()
                await session.execute(
                    update(RunRow)
                    .where(RunRow.id == run_id, RunRow.status != RunStatus.CANCELLED)
                    .values(**values)
                )
                await session.refresh(row)
            else:
                row.status = status
                row.error_code = error_code
                if status == RunStatus.RUNNING and row.started_at is None:
                    row.started_at = func.now()
            await session.flush()
            await session.refresh(row)
            return _run_from_row(row)

    async def count_active_runs(self, user_id: str) -> int:
        async with AsyncSession(self.engine) as session:
            result = await session.scalar(
                select(func.count(RunRow.id))
                .select_from(RunRow)
                .join(ThreadRow, ThreadRow.id == RunRow.thread_id)
                .where(
                    ThreadRow.user_id == user_id,
                    RunRow.status.in_([RunStatus.QUEUED, RunStatus.RUNNING]),
                )
            )
            return result or 0

    async def append_event(self, run: Run, event_type: str, payload: dict[str, Any]) -> StoredEvent:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            next_seq_val = await session.scalar(
                select(func.coalesce(func.max(EventRow.seq), 0) + 1).where(
                    EventRow.thread_id == run.thread_id
                )
            )
            next_seq = next_seq_val or 0
            row = EventRow(
                thread_id=run.thread_id,
                run_id=run.id,
                seq=next_seq,
                type=event_type,
                payload_json=payload,
            )
            session.add(row)
            return StoredEvent(next_seq, run.thread_id, run.id, event_type, payload)

    async def list_events(
        self, thread_id: str, after: int = 0, run_id: str | None = None, limit: int = 1000
    ) -> list[StoredEvent]:
        async with AsyncSession(self.engine) as session:
            query = select(EventRow).where(
                EventRow.thread_id == thread_id, EventRow.seq > after
            )
            if run_id is not None:
                query = query.where(EventRow.run_id == run_id)
            rows = await session.scalars(
                query.order_by(EventRow.seq).limit(min(limit, 1000))
            )
            return [
                StoredEvent(row.seq, row.thread_id, row.run_id, row.type, row.payload_json)
                for row in rows
            ]

    async def request_approval(
        self,
        run_id: str,
        native_session_ref: str,
        tool_call_id: str,
        tool_name: str,
        tool_input: dict[str, Any],
        mutating: bool,
        interrupt_id: str,
        execution_token: str,
        public_events: list[dict[str, Any]],
        ttl_seconds: int = 900,
    ) -> None:
        async with AsyncSession(self.engine) as session, session.begin():
            run = await session.get(RunRow, run_id)
            if run is None:
                raise HarnessError("NOT_FOUND", "Run not found", 404)
            if run.execution_token != execution_token:
                raise HarnessError("FENCED", "stale execution", 409)
            existing_interrupt = await session.get(InterruptRow, interrupt_id)
            if existing_interrupt is not None:
                if existing_interrupt.origin_run_id == run.id:
                    return
                raise HarnessError(
                    "INTERRUPT_CONFLICT",
                    "Interrupt ID already belongs to another Run",
                    409,
                )
            run.native_session_ref = native_session_ref
            run.status = RunStatus.INTERRUPTED
            run.error_code = None
            session.add(ToolCallRow(
                session_id=run.thread_id,
                id=tool_call_id,
                turn_id=run.id,
                name=tool_name,
                input_json=tool_input,
                idempotency_key=f"{run.thread_id}:{tool_call_id}",
                mutating=mutating,
                status="APPROVAL_REQUIRED",
                generation=run.generation,
                execution_token=execution_token,
            ))
            session.add(InterruptRow(
                id=interrupt_id,
                thread_id=run.thread_id,
                origin_run_id=run.id,
                tool_call_id=tool_call_id,
                engine_ref=tool_call_id,
                request_json={"tool_name": tool_name, "input": tool_input},
                status=InterruptStatus.OPEN,
                expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=ttl_seconds),
            ))
            for event in public_events:
                next_seq = await session.scalar(
                    select(func.coalesce(func.max(EventRow.seq), 0) + 1)
                    .where(EventRow.thread_id == run.thread_id)
                )
                session.add(EventRow(
                    thread_id=run.thread_id,
                    run_id=run.id,
                    seq=next_seq,
                    type=event["type"],
                    payload_json=event,
                ))

    async def resolve_interrupts_and_create_turn(
        self,
        thread_id: str,
        run_id: str,
        kind: RunKind,
        request_hash: str,
        execution_token: str,
        decisions: list[ApprovalDecision],
    ) -> Run:
        async with AsyncSession(self.engine) as session, session.begin():
            existing = await session.get(RunRow, run_id)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise HarnessError("RUN_ID_CONFLICT", "Run ID already exists", 409)
                return _run_from_row(existing)
            previous = await session.scalar(
                select(RunRow).where(RunRow.thread_id == thread_id)
                .order_by(RunRow.created_at.desc(), RunRow.id.desc()).limit(1)
            )
            if previous is None:
                raise HarnessError("NOT_FOUND", "Thread has no execution history", 404)
            if previous.execution_token != execution_token:
                raise HarnessError("FENCED", "stale execution", 409)
            open_rows = await session.scalars(
                select(InterruptRow).where(
                    InterruptRow.thread_id == thread_id,
                    InterruptRow.status == InterruptStatus.OPEN,
                ).with_for_update()
            )
            open_items = list(open_rows)
            expected = {item.id for item in open_items}
            provided = [decision.interrupt_id for decision in decisions]
            if not open_items or set(provided) != expected or len(provided) != len(expected):
                raise HarnessError("INVALID_RESUME", "resume must resolve every open interrupt", 409)
            by_id = {item.id: item for item in open_items}
            for decision in decisions:
                row = by_id[decision.interrupt_id]
                row.status = (
                    InterruptStatus.CANCELLED
                    if decision.status == "cancelled"
                    else InterruptStatus.RESOLVED
                )
                row.response_json = {"approved": decision.approved, "message": decision.message}
                row.resolution_run_id = run_id
            session.add(RunRow(
                id=run_id,
                thread_id=thread_id,
                kind=kind,
                status=RunStatus.QUEUED,
                request_hash=request_hash,
                generation=previous.generation + 1,
                execution_token=execution_token,
                native_session_ref=previous.native_session_ref,
            ))
            created = await session.get(RunRow, run_id)
            assert created is not None
            return _run_from_row(created)

    async def get_tool_call(self, session_id: str, call_id: str) -> ToolCallRecord | None:
        async with AsyncSession(self.engine) as session:
            row = await session.get(ToolCallRow, (session_id, call_id))
            return _tool_call_from_row(row) if row is not None else None

    async def begin_tool_execution(self, call: ToolCall, execution_token: str) -> ToolResult | None:
        async with AsyncSession(self.engine) as session, session.begin():
            run = await session.get(RunRow, call.turn_id)
            if run is None or run.execution_token != execution_token:
                raise HarnessError("FENCED", "stale execution", 409)
            row = await session.get(ToolCallRow, (call.session_id, call.id))
            if row is not None and row.status == "SUCCEEDED":
                return _tool_call_from_row(row).result
            if row is not None and row.status == "DISPATCHED" and call.mutating:
                raise HarnessError("EXECUTION_UNKNOWN", "tool outcome is unknown", 409)
            if row is None:
                row = ToolCallRow(
                    session_id=call.session_id,
                    id=call.id,
                    turn_id=call.turn_id,
                    name=call.name,
                    input_json=call.input,
                    idempotency_key=call.idempotency_key,
                    mutating=call.mutating,
                    status="DISPATCHED",
                    generation=run.generation,
                    execution_token=execution_token,
                )
                session.add(row)
            else:
                row.status = "DISPATCHED"
                row.execution_token = execution_token
                row.generation = run.generation
            return None

    async def commit_tool_result(self, call: ToolCall, result: ToolResult, execution_token: str) -> None:
        async with AsyncSession(self.engine) as session, session.begin():
            run = await session.get(RunRow, call.turn_id)
            row = await session.get(ToolCallRow, (call.session_id, call.id))
            if run is None or run.execution_token != execution_token:
                raise HarnessError("FENCED", "stale execution", 409)
            if row is None:
                raise HarnessError("NOT_FOUND", "ToolCall not found", 404)
            row.status = "SUCCEEDED"
            row.result_json = {"content": result.content, "is_error": result.is_error}
            row.execution_token = execution_token

    async def mark_tool_unknown(self, call: ToolCall, execution_token: str) -> None:
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(ToolCallRow, (call.session_id, call.id))
            if row is None:
                raise HarnessError("NOT_FOUND", "ToolCall not found", 404)
            row.status = "UNKNOWN"
            row.execution_token = execution_token

    async def acquire_workspace_lease(
        self, user_id: str, workspace_id: str, pvc_name: str, workspace_path: str,
        generation: int, execution_token: str,
    ) -> WorkspaceLease:
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(WorkspaceLeaseRow, (user_id, workspace_id))
            if row is None:
                row = WorkspaceLeaseRow(
                    user_id=user_id, workspace_id=workspace_id, pvc_name=pvc_name,
                    generation=generation, execution_token=execution_token,
                )
                session.add(row)
            else:
                row.pvc_name = pvc_name
                row.generation = generation
                row.execution_token = execution_token
            return WorkspaceLease(user_id, workspace_id, pvc_name, generation, execution_token, workspace_path)

    async def renew_workspace_lease(self, lease: WorkspaceLease, execution_token: str) -> WorkspaceLease:
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(WorkspaceLeaseRow, (lease.user_id, lease.workspace_id))
            if row is None or row.generation != lease.generation:
                raise HarnessError("FENCED", "stale workspace lease", 409)
            row.execution_token = execution_token
            return WorkspaceLease(
                lease.user_id, lease.workspace_id, row.pvc_name,
                row.generation, execution_token, lease.workspace_path,
            )

    async def release_workspace_lease(self, lease: WorkspaceLease) -> None:
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(WorkspaceLeaseRow, (lease.user_id, lease.workspace_id))
            if row is not None:
                if row.execution_token != lease.execution_token:
                    raise HarnessError("FENCED", "stale workspace lease", 409)
                await session.delete(row)

    async def create_execution_session(
        self,
        session_id: str,
        backend_ref: str,
        native_session_ref: str | None,
        runner_url: str,
        runner_token: str,
        thread_id: str,
        user_id: str,
        engine: Engine,
        workspace_path: str,
        home_path: str,
        pvc_name: str,
        model: str | None,
        lease: CredentialLease,
    ) -> ExecutionSession:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = ExecutionSessionRow(
                id=session_id,
                backend_ref=backend_ref,
                native_session_ref=native_session_ref,
                runner_url=runner_url,
                thread_id=thread_id,
                user_id=user_id,
                engine=engine,
                workspace_path=workspace_path,
                home_path=home_path,
                pvc_name=pvc_name,
                model=model,
                status=ExecutionSessionStatus.ACTIVE,
                cleaned_up=0,
            )
            session.add(row)
            spec = SessionSpec(
                thread_id=row.thread_id,
                user_id=row.user_id,
                engine=row.engine,
                workspace_path=row.workspace_path,
                home_path=row.home_path,
                pvc_name=row.pvc_name,
                model=row.model,
                lease=lease,
                native_session_ref=row.native_session_ref,
            )
            return ExecutionSession(
                id=row.id,
                backend_ref=row.backend_ref,
                native_session_ref=row.native_session_ref,
                runner_url=row.runner_url,
                runner_token=runner_token,
                spec=spec,
            )

    async def active_execution_sessions(self) -> list[ExecutionSession]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(ExecutionSessionRow).where(
                    ExecutionSessionRow.cleaned_up == 0,
                    ExecutionSessionRow.status.in_(
                        [ExecutionSessionStatus.STARTING, ExecutionSessionStatus.ACTIVE]
                    ),
                )
            )
            sessions = []
            for row in rows:
                spec = SessionSpec(
                    thread_id=row.thread_id,
                    user_id=row.user_id,
                    engine=row.engine,
                    workspace_path=row.workspace_path,
                    home_path=row.home_path,
                    pvc_name=row.pvc_name,
                    model=row.model,
                    lease=None,
                    native_session_ref=row.native_session_ref,
                )
                sessions.append(
                    ExecutionSession(
                        id=row.id,
                        backend_ref=row.backend_ref,
                        native_session_ref=row.native_session_ref,
                        runner_url=row.runner_url,
                        runner_token=None,
                        spec=spec,
                    )
                )
            return sessions

    async def complete_execution_session(self, session_id: str, final_status: ExecutionSessionStatus) -> None:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(ExecutionSessionRow, session_id)
            if row is None:
                raise HarnessError("NOT_FOUND", "Execution session not found", 404)
            row.status = final_status
            row.cleaned_up = 1

    async def create_lease(
        self, lease_id: str, provider_ref: str, endpoint: str, expires_at: datetime, thread_id: str
    ) -> None:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            existing = await session.get(CredentialLeaseRow, lease_id)
            if existing is not None:
                existing.revoked = 0
                existing.expires_at = expires_at
                existing.endpoint = endpoint
                return
            row = CredentialLeaseRow(
                id=lease_id,
                provider_ref=provider_ref,
                endpoint=endpoint,
                expires_at=expires_at,
                revoked=0,
                thread_id=thread_id,
            )
            session.add(row)

    async def revoke_lease(self, lease_id: str) -> None:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(CredentialLeaseRow, lease_id)
            if row is None:
                raise HarnessError("NOT_FOUND", "Credential lease not found", 404)
            row.revoked = 1

    async def active_leases(self) -> list[CredentialLease]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(CredentialLeaseRow).where(
                    CredentialLeaseRow.revoked == 0,
                    CredentialLeaseRow.expires_at > func.now(),
                )
            )
            return [
                CredentialLease(
                    provider_ref=row.id,
                    endpoint=row.endpoint,
                    token="",  # Empty token for recovery safety
                    expires_at=row.expires_at.replace(tzinfo=UTC) if row.expires_at and row.expires_at.tzinfo is None else row.expires_at
                )
                for row in rows
            ]

    async def runs_in_status(self, statuses: list[RunStatus]) -> list[Run]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(RunRow).where(RunRow.status.in_(statuses))
            )
            return [_run_from_row(row) for row in rows]

    async def create_interrupt(
        self,
        interrupt_id: str,
        thread_id: str,
        origin_run_id: str,
        tool_call_id: str,
        engine_ref: str,
        request: dict[str, Any],
        ttl_seconds: int,
    ) -> InterruptRecord:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            # Store naive UTC datetime in SQLite
            expires_at = datetime.now(UTC).replace(tzinfo=None) + timedelta(seconds=ttl_seconds)
            row = InterruptRow(
                id=interrupt_id,
                thread_id=thread_id,
                origin_run_id=origin_run_id,
                tool_call_id=tool_call_id,
                engine_ref=engine_ref,
                request_json=request,
                status=InterruptStatus.OPEN,
                expires_at=expires_at,
            )
            session.add(row)
            return _interrupt_row_to_record(row)

    async def open_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(InterruptRow).where(
                    InterruptRow.thread_id == thread_id,
                    InterruptRow.status == InterruptStatus.OPEN,
                )
            )
            return [_interrupt_row_to_record(row) for row in rows]

    async def get_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(InterruptRow).where(InterruptRow.thread_id == thread_id)
            )
            return [_interrupt_row_to_record(row) for row in rows]

    async def resolve_interrupt(
        self,
        interrupt_id: str,
        resolution_run_id: str,
        status: InterruptStatus,
        response: dict[str, Any] | None,
    ) -> None:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            if status not in [InterruptStatus.RESOLVED, InterruptStatus.CANCELLED]:
                raise HarnessError(
                    "INVALID_STATUS",
                    f"Can only resolve to {InterruptStatus.RESOLVED} or {InterruptStatus.CANCELLED}",
                    409,
                )
            # Load the row first to check status and update
            row = await session.get(InterruptRow, interrupt_id)
            if row is None:
                raise HarnessError("INTERRUPT_CONFLICT", "interrupt is already resolved or invalid", 409)
            if row.status != InterruptStatus.OPEN:
                raise HarnessError("INTERRUPT_CONFLICT", "interrupt is already resolved or invalid", 409)
            row.status = status
            row.response_json = response
            row.resolution_run_id = resolution_run_id

    async def _update_interrupts_with_predicate(
        self,
        select_predicate,
        update_values,
    ) -> list[InterruptRecord]:
        """Helper for shared select IDs -> conditional update -> fetch pattern."""
        async with AsyncSession(self.engine) as session, session.begin():
            # First get the IDs
            id_result = await session.execute(select(InterruptRow.id).where(*select_predicate))
            ids = [row[0] for row in id_result]

            if not ids:
                return []

            # Update with the same predicate to prevent race conditions
            await session.execute(
                update(InterruptRow)
                .where(*select_predicate, InterruptRow.id.in_(ids))
                .values(update_values)
                .execution_options(synchronize_session=False)
            )

            # Fetch the updated records
            result = await session.execute(select(InterruptRow).where(InterruptRow.id.in_(ids)))
            rows = result.scalars().all()

            return [_interrupt_row_to_record(row) for row in rows]

    async def expire_open_interrupts(self, now: datetime) -> list[InterruptRecord]:
        await self._verify_fencing()
        naive_now = now.replace(tzinfo=None) if now.tzinfo else now
        return await self._update_interrupts_with_predicate(
            select_predicate=(
                InterruptRow.status == InterruptStatus.OPEN,
                InterruptRow.expires_at <= naive_now,
            ),
            update_values={"status": InterruptStatus.EXPIRED},
        )

    async def invalidate_open_interrupts(self, thread_id: str) -> list[InterruptRecord]:
        await self._verify_fencing()
        return await self._update_interrupts_with_predicate(
            select_predicate=(
                InterruptRow.thread_id == thread_id,
                InterruptRow.status == InterruptStatus.OPEN,
            ),
            update_values={"status": InterruptStatus.INVALIDATED},
        )

    async def invalidate_all_open_interrupts(self) -> list[InterruptRecord]:
        await self._verify_fencing()
        return await self._update_interrupts_with_predicate(
            select_predicate=(InterruptRow.status == InterruptStatus.OPEN,),
            update_values={"status": InterruptStatus.INVALIDATED},
        )

    async def active_execution_sessions_for_thread(self, thread_id: str) -> list[ExecutionSession]:
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(ExecutionSessionRow).where(
                    ExecutionSessionRow.thread_id == thread_id,
                    ExecutionSessionRow.cleaned_up == 0,
                    ExecutionSessionRow.status.in_(
                        [ExecutionSessionStatus.STARTING, ExecutionSessionStatus.ACTIVE]
                    ),
                )
            )
            sessions = []
            for row in rows:
                spec = SessionSpec(
                    thread_id=row.thread_id,
                    user_id=row.user_id,
                    engine=row.engine,
                    workspace_path=row.workspace_path,
                    home_path=row.home_path,
                    pvc_name=row.pvc_name,
                    model=row.model,
                    lease=None,
                    native_session_ref=row.native_session_ref,
                )
                sessions.append(
                    ExecutionSession(
                        id=row.id,
                        backend_ref=row.backend_ref,
                        native_session_ref=row.native_session_ref,
                        runner_url=row.runner_url,
                        runner_token=None,
                        spec=spec,
                    )
                )
            return sessions

    async def active_leases_for_thread(self, thread_id: str) -> list[CredentialLease]:
        async with AsyncSession(self.engine) as session:
            # Get leases explicitly tied to this thread_id only
            rows = await session.scalars(
                select(CredentialLeaseRow).where(
                    CredentialLeaseRow.thread_id == thread_id,
                    CredentialLeaseRow.revoked == 0,
                    CredentialLeaseRow.expires_at > func.now(),
                )
            )
            return [
                CredentialLease(
                    provider_ref=row.id,
                    endpoint=row.endpoint,
                    token="",  # Empty token for safety
                    expires_at=row.expires_at.replace(tzinfo=UTC) if row.expires_at and row.expires_at.tzinfo is None else row.expires_at
                )
                for row in rows
            ]

    async def update_native_session_ref(self, session_id: str, native_session_ref: str) -> None:
        await self._verify_fencing()
        async with AsyncSession(self.engine) as session, session.begin():
            row = await session.get(ExecutionSessionRow, session_id)
            if row is None:
                raise HarnessError("NOT_FOUND", "Execution session not found", 404)
            row.native_session_ref = native_session_ref
