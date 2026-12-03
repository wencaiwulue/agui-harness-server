from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    DateTime,
    Enum,
    Integer,
    String,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.sqlite import JSON as SQLiteJSON
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import JSON, TypeDecorator

from agui_harness.domain import (
    Engine,
    ExecutionSessionStatus,
    InterruptStatus,
    RunKind,
    RunStatus,
)


class DialectAgnosticJSON(TypeDecorator):
    impl = JSON
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(JSONB())
        elif dialect.name == "sqlite":
            return dialect.type_descriptor(SQLiteJSON())
        return dialect.type_descriptor(JSON())


class Base(DeclarativeBase):
    pass


class ThreadRow(Base):
    __tablename__ = "threads"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    workspace_id: Mapped[str] = mapped_column(String, nullable=False)
    engine: Mapped[Engine] = mapped_column(Enum(Engine), nullable=False)
    model: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())


class RunRow(Base):
    __tablename__ = "runs"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    thread_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    kind: Mapped[RunKind] = mapped_column(Enum(RunKind), nullable=False)
    status: Mapped[RunStatus] = mapped_column(Enum(RunStatus), nullable=False, default=RunStatus.QUEUED)
    request_hash: Mapped[str] = mapped_column(String, nullable=False)
    error_code: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())


class EventRow(Base):
    __tablename__ = "events"

    thread_id: Mapped[str] = mapped_column(String, primary_key=True)
    seq: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    type: Mapped[str] = mapped_column(String, nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(DialectAgnosticJSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())


class InterruptRow(Base):
    __tablename__ = "interrupts"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    thread_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    origin_run_id: Mapped[str] = mapped_column(String, nullable=False)
    tool_call_id: Mapped[str] = mapped_column(String, nullable=False)
    engine_ref: Mapped[str] = mapped_column(String, nullable=False)
    request_json: Mapped[dict[str, Any]] = mapped_column(DialectAgnosticJSON, nullable=False)
    response_json: Mapped[dict[str, Any] | None] = mapped_column(DialectAgnosticJSON, nullable=True)
    status: Mapped[InterruptStatus] = mapped_column(Enum(InterruptStatus), nullable=False, default=InterruptStatus.OPEN)
    resolution_run_id: Mapped[str | None] = mapped_column(String, nullable=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())


class ExecutionSessionRow(Base):
    __tablename__ = "execution_sessions"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    backend_ref: Mapped[str] = mapped_column(String, nullable=False)
    native_session_ref: Mapped[str | None] = mapped_column(String, nullable=True)
    runner_url: Mapped[str] = mapped_column(String, nullable=False)
    thread_id: Mapped[str] = mapped_column(String, nullable=False)
    user_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    engine: Mapped[Engine] = mapped_column(Enum(Engine), nullable=False)
    workspace_path: Mapped[str] = mapped_column(String, nullable=False)
    home_path: Mapped[str] = mapped_column(String, nullable=False)
    pvc_name: Mapped[str] = mapped_column(String, nullable=False)
    model: Mapped[str | None] = mapped_column(String, nullable=True)
    status: Mapped[ExecutionSessionStatus] = mapped_column(Enum(ExecutionSessionStatus), nullable=False, default=ExecutionSessionStatus.ACTIVE)
    cleaned_up: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())


class CredentialLeaseRow(Base):
    __tablename__ = "credential_leases"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    provider_ref: Mapped[str] = mapped_column(String, nullable=False)
    endpoint: Mapped[str] = mapped_column(String, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    revoked: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    thread_id: Mapped[str] = mapped_column(String, nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now())
