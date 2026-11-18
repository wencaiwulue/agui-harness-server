"""Inbox store for durable event ingestion."""
import uuid
from datetime import datetime, timezone
from typing import Any
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from agui_harness.store.inbox_models import InboxEventRow


def _row_to_dict(row: InboxEventRow) -> dict[str, Any]:
    """Convert an InboxEventRow to a consistent dict representation."""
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


def _eager_row_to_dict(row: InboxEventRow) -> dict[str, Any]:
    """Convert an InboxEventRow to a dict, eagerly loading attributes first."""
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

        # Build dict directly from inputs first
        new_event_dict = {
            "event_id": event_id,
            "event_type": "webhook",
            "user_id": user_id,
            "thread_id": thread_id,
            "run_id": run_id,
            "source": source,
            "source_event_id": source_event_id,
            "request_hash": request_hash,
            "payload_json": {"prompt": prompt},
            "status": "pending",
            "available_at": None,
            "created_at": None,
        }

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
                # Use our pre-built dict to avoid lazy loading
                return new_event_dict, False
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
                    return _eager_row_to_dict(existing), True
                # If no existing row found (unlikely), re-raise
                raise

    async def create_followup_event(
        self,
        user_id: str,
        thread_id: str,
        run_at: str,
        prompt: str,
        request_hash: str
    ) -> dict[str, Any]:
        """
        Create a followup event in the inbox.

        Returns the event dict.
        """
        event_id = uuid.uuid4().hex
        run_id = uuid.uuid4().hex

        # Parse run_at for available_at
        available_at = None
        try:
            dt = datetime.fromisoformat(run_at.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            available_at = dt.isoformat()
        except (ValueError, AttributeError):
            pass

        # Build dict directly from inputs first
        new_event_dict = {
            "event_id": event_id,
            "event_type": "followup",
            "user_id": user_id,
            "thread_id": thread_id,
            "run_id": run_id,
            "source": "followup",
            "source_event_id": event_id,
            "request_hash": request_hash,
            "payload_json": {"prompt": prompt, "run_at": run_at},
            "status": "pending",
            "available_at": available_at,
            "created_at": None,
        }

        row = InboxEventRow(
            event_id=event_id,
            event_type="followup",
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            source="followup",
            source_event_id=event_id,
            request_hash=request_hash,
            payload_json={"prompt": prompt, "run_at": run_at},
            status="pending",
        )

        # Parse run_at to set available_at
        try:
            dt = datetime.fromisoformat(run_at.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            row.available_at = dt
        except (ValueError, AttributeError):
            pass

        async with AsyncSession(self.store.engine) as session:
            async with session.begin():
                session.add(row)
            # Use our pre-built dict to avoid lazy loading
            return new_event_dict
