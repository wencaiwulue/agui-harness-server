from __future__ import annotations
from datetime import datetime

from sqlalchemy import (
    Column,
    DateTime,
    Enum,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.orm import declarative_base
from sqlalchemy.dialects.sqlite import JSON as SQLiteJSON
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.types import TypeDecorator, JSON

from agui_harness.domain import Engine, RunKind, RunStatus, InterruptStatus, ExecutionSessionStatus


class DialectAgnosticJSON(TypeDecorator):
    impl = JSON
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(JSONB())
        elif dialect.name == "sqlite":
            return dialect.type_descriptor(SQLiteJSON())
        return dialect.type_descriptor(JSON())

Base = declarative_base()


class ThreadRow(Base):
    __tablename__ = "threads"

    id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False, index=True)
    workspace_id = Column(String, nullable=False)
    engine = Column(Enum(Engine), nullable=False)
    model = Column(String, nullable=True)
    created_at = Column(DateTime, nullable=False, server_default=func.now())


class RunRow(Base):
    __tablename__ = "runs"

    id = Column(String, primary_key=True)
    thread_id = Column(String, nullable=False, index=True)
    kind = Column(Enum(RunKind), nullable=False)
    status = Column(Enum(RunStatus), nullable=False, default=RunStatus.QUEUED)
    request_hash = Column(String, nullable=False)
    error_code = Column(String, nullable=True)
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    started_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())



class EventRow(Base):
    __tablename__ = "events"

    thread_id = Column(String, primary_key=True)
    seq = Column(Integer, primary_key=True)
    run_id = Column(String, nullable=False, index=True)
    type = Column(String, nullable=False)
    payload_json = Column(DialectAgnosticJSON, nullable=False)
    created_at = Column(DateTime, nullable=False, server_default=func.now())


class InterruptRow(Base):
    __tablename__ = "interrupts"

    id = Column(String, primary_key=True)
    thread_id = Column(String, nullable=False, index=True)
    origin_run_id = Column(String, nullable=False)
    tool_call_id = Column(String, nullable=False)
    engine_ref = Column(String, nullable=False)
    request_json = Column(DialectAgnosticJSON, nullable=False)
    response_json = Column(DialectAgnosticJSON, nullable=True)
    status = Column(Enum(InterruptStatus), nullable=False, default=InterruptStatus.OPEN)
    resolution_run_id = Column(String, nullable=True)
    expires_at = Column(DateTime, nullable=False)
    created_at = Column(DateTime, nullable=False, server_default=func.now())


class ExecutionSessionRow(Base):
    __tablename__ = "execution_sessions"

    id = Column(String, primary_key=True)
    backend_ref = Column(String, nullable=False)
    native_session_ref = Column(String, nullable=True)
    runner_url = Column(String, nullable=False)
    thread_id = Column(String, nullable=False)
    user_id = Column(String, nullable=False, index=True)
    engine = Column(Enum(Engine), nullable=False)
    workspace_path = Column(String, nullable=False)
    home_path = Column(String, nullable=False)
    pvc_name = Column(String, nullable=False)
    model = Column(String, nullable=True)
    status = Column(Enum(ExecutionSessionStatus), nullable=False, default=ExecutionSessionStatus.ACTIVE)
    cleaned_up = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime, nullable=False, server_default=func.now())


class CredentialLeaseRow(Base):
    __tablename__ = "credential_leases"

    id = Column(String, primary_key=True)
    provider_ref = Column(String, nullable=False)
    endpoint = Column(String, nullable=False)
    expires_at = Column(DateTime, nullable=False)
    revoked = Column(Integer, nullable=False, default=0)
    thread_id = Column(String, nullable=False, index=True)
    created_at = Column(DateTime, nullable=False, server_default=func.now())
