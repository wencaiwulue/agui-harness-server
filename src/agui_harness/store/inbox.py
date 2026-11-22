"""Inbox store for durable event ingestion."""
import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from agui_harness.errors import HarnessError
from agui_harness.store.fencing import FencedExecutionError, get_fencing_context
from agui_harness.store.inbox_models import InboxEventRow


def _extract_row_values(row: InboxEventRow) -> dict[str, Any]:
    """Extract all values from a row while it's still attached to a session."""
    return {
        "event_id": row.event_id,
        "event_type": row.event_type,
        "user_id": row.user_id,
        "thread_id": row.thread_id,
        "run_id": row.run_id,
        "source": row.source,
        "source_event_id": row.source_event_id,
        "request_hash": row.request_hash,
        "payload_json": row.payload_json,
        "status": row.status,
        "available_at": row.available_at.isoformat() if row.available_at else None,
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "workflow_run_id": row.workflow_run_id,
    }


def _compute_request_hash(raw_request: Any) -> str:
    """Compute a hash of the raw request for idempotency."""
    return hashlib.sha256(
        json.dumps(raw_request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _build_payload_envelope(
    request: dict[str, Any],
    request_hash: str,
    run_at: str | None = None
) -> dict[str, Any]:
    """Build the standard payload envelope for storage and dispatch.

    All events store this envelope in payload_json for consistent handling.
    """
    envelope = {
        "request": request,
        "request_hash": request_hash
    }
    if run_at is not None:
        envelope["run_at"] = run_at
    return envelope


class InboxStore:
    """Store for inbox events with deduplication and durability guarantees."""

    def __init__(self, store):
        """Initialize with a store (SQLiteStore or PostgresStore)."""
        self.store = store

    async def get_event(self, event_id: str) -> dict[str, Any] | None:
        """Get an inbox event by ID.

        Args:
            event_id: The event ID to retrieve

        Returns:
            The event dict, or None if not found
        """
        async with AsyncSession(self.store.engine) as session:
            row = await session.get(InboxEventRow, event_id)
            if row is None:
                return None
            return _extract_row_values(row)

    async def get_active_for_run(self, run_id: str) -> dict[str, Any] | None:
        """Return the non-cancel event awaiting terminal completion for a run."""
        async with AsyncSession(self.store.engine) as session:
            row = await session.scalar(
                select(InboxEventRow)
                .where(
                    InboxEventRow.run_id == run_id,
                    InboxEventRow.event_type != "cancel",
                    InboxEventRow.status.in_(("dispatched", "running")),
                )
                .order_by(InboxEventRow.created_at.desc())
                .limit(1)
            )
            return _extract_row_values(row) if row is not None else None

    async def mark_dispatched(self, event_id: str, workflow_run_id: str | None) -> bool:
        """Mark an event as dispatched (picked up by a worker).

        This is idempotent - if the event is already marked with the same
        workflow_run_id, it succeeds. If it's marked with a different token,
        it fails.

        If workflow_run_id is None, just updates status to "dispatched" without
        assigning a workflow_run_id (no fencing). This is used for API dispatch
        where the actual fencing happens later in mark_running.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token), or None

        Returns:
            True if the update succeeded, False if the event wasn't found

        Raises:
            FencedExecutionError: If the event is already claimed by another workflow
        """
        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                # First get the current state
                row = await session.get(InboxEventRow, event_id)
                if row is None:
                    return False

                # If workflow_run_id is None, just mark status as dispatched if not already in a terminal state
                if workflow_run_id is None:
                    if row.status not in ("dispatched", "running", "done", "error", "cancelled"):
                        row.status = "dispatched"
                        # Do NOT set workflow_run_id - leaves it for mark_running to claim
                    return True

                # Check if already claimed by another workflow
                if row.workflow_run_id is not None and row.workflow_run_id != workflow_run_id:
                    raise FencedExecutionError(
                        f"Event {event_id} already claimed by workflow {row.workflow_run_id}"
                    )

                # Update if not already dispatched or same workflow
                if row.status not in ("dispatched", "running", "done", "error", "cancelled"):
                    row.status = "dispatched"
                    row.workflow_run_id = workflow_run_id
                elif row.workflow_run_id == workflow_run_id:
                    # Same workflow - okay, no change needed
                    pass
                else:
                    raise FencedExecutionError(
                        f"Event {event_id} already claimed by workflow {row.workflow_run_id}"
                    )

                return True

    async def mark_running(self, event_id: str, workflow_run_id: str) -> bool:
        """Mark an event as running (execution started).

        Conditional update: only succeeds if workflow_run_id matches.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token)

        Returns:
            True if the update succeeded

        Raises:
            FencedExecutionError: If the workflow_run_id doesn't match
        """
        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                row = await session.get(InboxEventRow, event_id)
                if row is None:
                    return False

                if row.workflow_run_id is not None and row.workflow_run_id != workflow_run_id:
                    raise FencedExecutionError(
                        f"Event {event_id} owned by workflow {row.workflow_run_id}, not {workflow_run_id}"
                    )

                # Update - set to running and record started_at
                row.status = "running"
                row.workflow_run_id = workflow_run_id  # Claim if not already claimed
                row.started_at = func.now()

                return True

    async def mark_done(self, event_id: str, workflow_run_id: str) -> bool:
        """Mark an event as done (successful execution).

        Conditional update: only succeeds if workflow_run_id matches.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token)

        Returns:
            True if the update succeeded

        Raises:
            FencedExecutionError: If the workflow_run_id doesn't match
        """
        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                row = await session.get(InboxEventRow, event_id)
                if row is None:
                    return False

                if row.workflow_run_id is not None and row.workflow_run_id != workflow_run_id:
                    raise FencedExecutionError(
                        f"Event {event_id} owned by workflow {row.workflow_run_id}, not {workflow_run_id}"
                    )

                # Check if already in terminal state with same token - allow idempotent
                if row.status in ("done", "error", "cancelled"):
                    if row.workflow_run_id == workflow_run_id:
                        return True
                    raise FencedExecutionError(
                        f"Event {event_id} already in terminal state by workflow {row.workflow_run_id}"
                    )

                # Update - set to done and record finished_at
                row.status = "done"
                row.workflow_run_id = workflow_run_id
                row.finished_at = func.now()

                return True

    async def mark_error(self, event_id: str, workflow_run_id: str, error_code: str) -> bool:
        """Mark an event as error (execution failed).

        Conditional update: only succeeds if workflow_run_id matches.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token)
            error_code: Safe error code (no secrets/stack traces)

        Returns:
            True if the update succeeded

        Raises:
            FencedExecutionError: If the workflow_run_id doesn't match
        """
        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                row = await session.get(InboxEventRow, event_id)
                if row is None:
                    return False

                if row.workflow_run_id is not None and row.workflow_run_id != workflow_run_id:
                    raise FencedExecutionError(
                        f"Event {event_id} owned by workflow {row.workflow_run_id}, not {workflow_run_id}"
                    )

                # Check if already in terminal state with same token - allow idempotent
                if row.status in ("done", "error", "cancelled"):
                    if row.workflow_run_id == workflow_run_id:
                        return True
                    raise FencedExecutionError(
                        f"Event {event_id} already in terminal state by workflow {row.workflow_run_id}"
                    )

                # Update - set to error and record finished_at
                row.status = "error"
                row.workflow_run_id = workflow_run_id
                row.error_code = error_code
                row.finished_at = func.now()

                return True

    async def mark_cancelled(self, event_id: str, workflow_run_id: str) -> bool:
        """Mark an event as cancelled (execution cancelled).

        Conditional update: only succeeds if workflow_run_id matches.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token)

        Returns:
            True if the update succeeded

        Raises:
            FencedExecutionError: If the workflow_run_id doesn't match
        """
        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                row = await session.get(InboxEventRow, event_id)
                if row is None:
                    return False

                if row.workflow_run_id is not None and row.workflow_run_id != workflow_run_id:
                    raise FencedExecutionError(
                        f"Event {event_id} owned by workflow {row.workflow_run_id}, not {workflow_run_id}"
                    )

                # Check if already in terminal state with same token - allow idempotent
                if row.status in ("done", "error", "cancelled"):
                    if row.workflow_run_id == workflow_run_id:
                        return True
                    raise FencedExecutionError(
                        f"Event {event_id} already in terminal state by workflow {row.workflow_run_id}"
                    )

                # Update - set to cancelled and record finished_at
                row.status = "cancelled"
                row.workflow_run_id = workflow_run_id
                row.finished_at = func.now()

                return True

    async def verify_fencing(self, event_id: str | None) -> None:
        """Verify that the current fencing context matches the event.

        If there's no fencing context or no event_id, this is a no-op
        (supports legacy non-Temporal paths).

        Args:
            event_id: The event ID to verify (or None to skip)

        Raises:
            FencedExecutionError: If the event's workflow_run_id doesn't match context
        """
        if event_id is None:
            return

        ctx_event_id, ctx_workflow_run_id = get_fencing_context()
        if ctx_workflow_run_id is None:
            return

        async with AsyncSession(self.store.engine) as session:
            row = await session.get(InboxEventRow, event_id)
            if row is None:
                return

            if row.workflow_run_id is not None and row.workflow_run_id != ctx_workflow_run_id:
                raise FencedExecutionError(
                    f"Cannot write: event {event_id} owned by workflow {row.workflow_run_id}"
                )

    async def create_webhook_event(
        self,
        source: str,
        user_id: str,
        thread_id: str,
        source_event_id: str,
        request_hash: str,
        prompt: str,
        normalized_request: dict[str, Any] | None = None
    ) -> tuple[dict[str, Any], bool]:
        """
        Create a webhook event in the inbox.

        Returns (event_dict, is_duplicate).
        On unique constraint violation, returns the existing event with duplicate=True.
        """
        event_id = uuid.uuid4().hex

        # Determine run_id: use normalized_request.runId if present, otherwise generate
        if normalized_request is not None and isinstance(normalized_request, dict) and "runId" in normalized_request:
            run_id = normalized_request["runId"]
        else:
            run_id = uuid.uuid4().hex

        # Build the normalized request if not provided
        if normalized_request is None:
            # Try to normalize, but fall back to prompt directly if that fails
            thread = await self.store.get_thread(thread_id)
            if thread:
                try:
                    from agui_harness.temporal.requests import (
                        normalize_to_run_agent_input,
                    )
                    normalized_request = normalize_to_run_agent_input(
                        prompt=prompt,
                        thread_id=thread_id,
                        run_id=run_id,
                        engine=thread.engine.value,
                        workspace=thread.workspace_id,
                        model=thread.model
                    )
                except Exception:
                    # If normalization fails, use prompt directly
                    normalized_request = prompt
            else:
                # Fallback: just use prompt directly
                normalized_request = prompt

        # Build the payload envelope
        payload_json = _build_payload_envelope(
            request=normalized_request,
            request_hash=request_hash
        )

        row = InboxEventRow(
            event_id=event_id,
            event_type="webhook",
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source=source,
            source_event_id=source_event_id,
            request_hash=request_hash,
            payload_json=payload_json,
            status="pending",
        )

        async with AsyncSession(self.store.engine) as session:
            try:
                async with session.begin():
                    session.add(row)
                    await session.flush()
                    await session.refresh(row)
                    # Extract all values while still in session
                    result = _extract_row_values(row)
                return result, False
            except IntegrityError:
                # Rollback the failed transaction
                await session.rollback()
                # Find the existing row
                existing = await session.scalar(
                    select(InboxEventRow).where(
                        InboxEventRow.source == source,
                        InboxEventRow.source_event_id == source_event_id,
                    )
                )
                if existing:
                    return _extract_row_values(existing), True
                # If no existing row found (unlikely), re-raise
                raise

    async def create_followup_event(
        self,
        user_id: str,
        thread_id: str,
        run_at: str,
        prompt: str,
        request_hash: str,
        source_event_id: str | None = None,
        normalized_request: dict[str, Any] | None = None,
        run_id: str | None = None
    ) -> tuple[dict[str, Any], bool]:
        """
        Create a followup event in the inbox.

        Returns (event_dict, is_duplicate).
        On unique constraint violation, returns the existing event with duplicate=True.

        If source_event_id is not provided, event_id will be used.
        If normalized_request is provided, uses that instead of building from prompt.
        If run_id is provided, uses that instead of generating a new one.
        """
        event_id = uuid.uuid4().hex
        actual_run_id = run_id if run_id is not None else uuid.uuid4().hex
        actual_source_event_id = source_event_id if source_event_id is not None else event_id

        # Parse run_at once for available_at
        available_at = None
        try:
            dt = datetime.fromisoformat(run_at.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            available_at = dt
        except (ValueError, AttributeError):
            pass

        # Build the normalized request if not provided
        if normalized_request is None:
            thread = await self.store.get_thread(thread_id)
            if thread:
                try:
                    from agui_harness.temporal.requests import (
                        normalize_to_run_agent_input,
                    )
                    normalized_request = normalize_to_run_agent_input(
                        prompt=prompt,
                        thread_id=thread_id,
                        run_id=actual_run_id,
                        engine=thread.engine.value,
                        workspace=thread.workspace_id,
                        model=thread.model
                    )
                except Exception:
                    # If normalization fails, use prompt directly
                    normalized_request = prompt
            else:
                normalized_request = prompt

        # Build the payload envelope with run_at
        payload_json = _build_payload_envelope(
            request=normalized_request,
            request_hash=request_hash,
            run_at=run_at
        )

        row = InboxEventRow(
            event_id=event_id,
            event_type="followup",
            user_id=user_id,
            thread_id=thread_id,
            run_id=actual_run_id,
            source="followup",
            source_event_id=actual_source_event_id,
            request_hash=request_hash,
            payload_json=payload_json,
            status="pending",
            available_at=available_at,
        )

        async with AsyncSession(self.store.engine) as session:
            try:
                async with session.begin():
                    session.add(row)
                    await session.flush()
                    await session.refresh(row)
                    # Extract all values while still in session
                    result = _extract_row_values(row)
                return result, False
            except IntegrityError:
                # Rollback the failed transaction
                await session.rollback()
                # Find the existing row
                existing = await session.scalar(
                    select(InboxEventRow).where(
                        InboxEventRow.source == "followup",
                        InboxEventRow.source_event_id == actual_source_event_id,
                    )
                )
                if existing:
                    return _extract_row_values(existing), True
                # If no existing row found (unlikely), re-raise
                raise

    async def list_pending(self, limit: int = 100) -> list[dict[str, Any]]:
        """
        List pending inbox events, ordered by available_at (ascending) then created_at (ascending).

        Args:
            limit: Maximum number of events to return

        Returns:
            List of pending event dicts, up to limit
        """
        async with AsyncSession(self.store.engine) as session:
            # Order by available_at (nulls last) then created_at
            stmt = (
                select(InboxEventRow)
                .where(InboxEventRow.status == "pending")
                .order_by(
                    InboxEventRow.available_at.nulls_first(),
                    InboxEventRow.created_at.asc()
                )
                .limit(limit)
            )
            result = await session.scalars(stmt)
            return [_extract_row_values(row) for row in result.all()]

    async def create_ag_ui_event(
        self,
        user_id: str,
        thread_id: str,
        run_id: str,
        event_type: str,
        raw_request: dict[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        """
        Create an AG-UI prompt, resume, or cancel event in the inbox.

        Args:
            user_id: The user ID from X-User-ID header
            thread_id: The thread ID
            run_id: The run ID (used as source_event_id for prompt/resume)
            event_type: "prompt", "resume", or "cancel"
            raw_request: The raw RunAgentInput dict or cancel request dict

        Returns:
            (event_dict, is_duplicate) if idempotent with same request_hash
            Raises HarnessError 409 if same source_event_id but different request_hash
            Raises HarnessError 404 if thread not found
            Raises HarnessError 403 if thread belongs to different user

        Idempotency:
            Same source + source_event_id + same request_hash: returns duplicate=True
            Same source + source_event_id + different request_hash: raises RUN_ID_CONFLICT 409
        """
        # Validate thread exists and belongs to user
        thread = await self.store.get_thread(thread_id)
        if thread is None:
            raise HarnessError("NOT_FOUND", "Thread not found", 404)
        if thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)

        # Compute request hash
        request_hash = _compute_request_hash(raw_request)

        # Build the payload envelope
        payload_json = _build_payload_envelope(
            request=raw_request,
            request_hash=request_hash
        )

        # Build the inbox event
        event_id = uuid.uuid4().hex

        # For cancel events, use deterministic source_event_id "cancel:{run_id}"
        # so repeated cancels are idempotent
        if event_type == "cancel":
            source_event_id = f"cancel:{run_id}"
        else:
            source_event_id = run_id

        row = InboxEventRow(
            event_id=event_id,
            event_type=event_type,
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source="agui",
            source_event_id=source_event_id,
            request_hash=request_hash,
            payload_json=payload_json,
            status="pending",
        )

        async with AsyncSession(self.store.engine) as session:
            try:
                async with session.begin():
                    session.add(row)
                    await session.flush()
                    await session.refresh(row)
                    result = _extract_row_values(row)
                return result, False
            except IntegrityError:
                await session.rollback()
                # Find the existing row
                existing = await session.scalar(
                    select(InboxEventRow).where(
                        InboxEventRow.source == "agui",
                        InboxEventRow.source_event_id == source_event_id,
                    )
                )
                if existing:
                    # Check for hash conflict
                    if existing.request_hash != request_hash:
                        raise HarnessError(
                            "RUN_ID_CONFLICT",
                            f"Source event ID {source_event_id} already exists with different request",
                            409
                        )
                    return _extract_row_values(existing), True
                # If no existing row found (unlikely), re-raise
                raise

    async def create_cron_event(
        self,
        user_id: str,
        thread_id: str,
        source_event_id: str,
        run_id: str,
        request_hash: str,
        raw_request: dict[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        """
        Create a cron event in the inbox.

        Args:
            user_id: The user ID
            thread_id: The thread ID
            source_event_id: Deterministic source_event_id for idempotency
            run_id: The run ID for this occurrence
            request_hash: The request hash
            raw_request: The raw request dict

        Returns:
            (event_dict, is_duplicate) if idempotent with same request_hash
            Raises HarnessError 409 if same source_event_id but different request_hash
            Raises HarnessError 404 if thread not found
            Raises HarnessError 403 if thread belongs to different user
        """
        # Validate thread exists and belongs to user
        thread = await self.store.get_thread(thread_id)
        if thread is None:
            raise HarnessError("NOT_FOUND", "Thread not found", 404)
        if thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)

        # Build the payload envelope
        payload_json = _build_payload_envelope(
            request=raw_request,
            request_hash=request_hash
        )

        # Build the inbox event
        event_id = uuid.uuid4().hex

        row = InboxEventRow(
            event_id=event_id,
            event_type="cron",
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source="cron",
            source_event_id=source_event_id,
            request_hash=request_hash,
            payload_json=payload_json,
            status="pending",
        )

        async with AsyncSession(self.store.engine) as session:
            try:
                async with session.begin():
                    session.add(row)
                    await session.flush()
                    await session.refresh(row)
                    result = _extract_row_values(row)
                return result, False
            except IntegrityError:
                await session.rollback()
                # Find the existing row
                existing = await session.scalar(
                    select(InboxEventRow).where(
                        InboxEventRow.source == "cron",
                        InboxEventRow.source_event_id == source_event_id,
                    )
                )
                if existing:
                    # Check for hash conflict
                    if existing.request_hash != request_hash:
                        raise HarnessError(
                            "RUN_ID_CONFLICT",
                            f"Cron occurrence {source_event_id} already exists with different request",
                            409
                        )
                    return _extract_row_values(existing), True
                # If no existing row found (unlikely), re-raise
                raise
