"""Inbox store for durable event ingestion."""
import uuid
from datetime import datetime, timezone
from typing import Any
from sqlalchemy import select, update, and_, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from agui_harness.store.inbox_models import InboxEventRow
from agui_harness.store.fencing import get_fencing_context, FencedExecutionError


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

    async def mark_dispatched(self, event_id: str, workflow_run_id: str) -> bool:
        """Mark an event as dispatched (picked up by a worker).

        This is idempotent - if the event is already marked with the same
        workflow_run_id, it succeeds. If it's marked with a different token,
        it fails.

        Args:
            event_id: The inbox event ID
            workflow_run_id: The Temporal workflow run ID (fencing token)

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
        prompt: str
    ) -> tuple[dict[str, Any], bool]:
        """
        Create a webhook event in the inbox.

        Returns (event_dict, is_duplicate).
        On unique constraint violation, returns the existing event with duplicate=True.
        """
        event_id = uuid.uuid4().hex
        run_id = uuid.uuid4().hex

        row = InboxEventRow(
            event_id=event_id,
            event_type="webhook",
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source=source,
            source_event_id=source_event_id,
            request_hash=request_hash,
            payload_json={"prompt": prompt},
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
        source_event_id: str | None = None
    ) -> tuple[dict[str, Any], bool]:
        """
        Create a followup event in the inbox.

        Returns (event_dict, is_duplicate).
        On unique constraint violation, returns the existing event with duplicate=True.

        If source_event_id is not provided, event_id will be used.
        """
        event_id = uuid.uuid4().hex
        run_id = uuid.uuid4().hex
        actual_source_event_id = source_event_id if source_event_id is not None else event_id

        # Parse run_at once for available_at
        available_at = None
        try:
            dt = datetime.fromisoformat(run_at.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            available_at = dt
        except (ValueError, AttributeError):
            pass

        row = InboxEventRow(
            event_id=event_id,
            event_type="followup",
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source="followup",
            source_event_id=actual_source_event_id,
            request_hash=request_hash,
            payload_json={"prompt": prompt, "run_at": run_at},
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
