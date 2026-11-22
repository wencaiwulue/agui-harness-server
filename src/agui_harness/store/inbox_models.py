from __future__ import annotations

from sqlalchemy import Column, DateTime, String, UniqueConstraint, func

from agui_harness.store.models import Base, DialectAgnosticJSON


class InboxEventRow(Base):
    __tablename__ = "inbox_events"

    event_id = Column(String, primary_key=True)
    event_type = Column(String, nullable=False)
    user_id = Column(String, nullable=True, index=True)
    thread_id = Column(String, nullable=True, index=True)
    run_id = Column(String, nullable=True, index=True)
    source = Column(String, nullable=False)
    source_event_id = Column(String, nullable=False)
    request_hash = Column(String, nullable=False)
    payload_json = Column(DialectAgnosticJSON, nullable=False)
    status = Column(String, nullable=False, index=True)
    available_at = Column(DateTime, nullable=True, server_default=func.now())
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    started_at = Column(DateTime, nullable=True)
    finished_at = Column(DateTime, nullable=True)
    error_code = Column(String, nullable=True)
    # Fencing token: Temporal workflow_run_id that owns this event
    workflow_run_id = Column(String, nullable=True, index=True)

    __table_args__ = (
        UniqueConstraint("source", "source_event_id", name="uix_source_event"),
    )
