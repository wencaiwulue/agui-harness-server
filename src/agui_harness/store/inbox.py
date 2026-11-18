"""Inbox store for durable event ingestion."""
import uuid
from datetime import datetime, timezone
from typing import Any
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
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
    }


class InboxStore:
    """Store for inbox events with deduplication and durability guarantees."""

    def __init__(self, store):
        """Initialize with a store (SQLiteStore or PostgresStore)."""
        self.store = store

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
