import asyncio
import json
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from claude_agent_sdk.types import (
    SessionKey,
    SessionListSubkeysKey,
    SessionStoreEntry,
    SessionStoreListEntry,
)
from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKeyConstraint,
    Identity,
    Integer,
    String,
    UniqueConstraint,
    delete,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from agui_harness.errors import HarnessError


class SessionBase(DeclarativeBase):
    pass


class NativeSessionRow(SessionBase):
    __tablename__ = "native_sessions"

    tenant_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    project_key: Mapped[str] = mapped_column(String(200), primary_key=True)
    session_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    next_sequence: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class NativeEntryRow(SessionBase):
    __tablename__ = "native_session_entries"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False)
    project_key: Mapped[str] = mapped_column(String(200), nullable=False)
    session_id: Mapped[str] = mapped_column(String(36), nullable=False)
    subpath: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    entry_uuid: Mapped[str | None] = mapped_column(String(64))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    committed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "project_key", "session_id", "subpath", "entry_uuid",
            name="uq_native_entry_uuid",
        ),
        UniqueConstraint(
            "tenant_id", "project_key", "session_id", "subpath", "sequence",
            name="uq_native_entry_sequence",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "project_key", "session_id"],
            ["native_sessions.tenant_id", "native_sessions.project_key", "native_sessions.session_id"],
            ondelete="CASCADE",
        ),
    )


def _merge_native_payload(existing: Any, incoming: Any) -> Any:
    if isinstance(existing, dict) and isinstance(incoming, dict):
        merged = dict(existing)
        for key, value in incoming.items():
            merged[key] = _merge_native_payload(merged[key], value) if key in merged else value
        return merged
    if isinstance(existing, list) and isinstance(incoming, list):
        return incoming if len(incoming) > len(existing) else existing
    return incoming if existing is None else existing


class PostgresSessionStore:
    def __init__(self, database_url: str, tenant_id: str, project_key: str) -> None:
        if not tenant_id or len(tenant_id) > 128:
            raise ValueError("tenant_id must contain 1..128 characters")
        if not project_key or len(project_key) > 200 or "/" in project_key or "\\" in project_key:
            raise ValueError("project_key must be a portable, non-path scope")
        self.engine: AsyncEngine = create_async_engine(database_url)
        self.tenant_id = tenant_id
        self.project_key = project_key

    async def migrate(self) -> None:
        async with self.engine.begin() as connection:
            await connection.run_sync(SessionBase.metadata.create_all)

    async def ensure_session(self, session_id: str) -> None:
        """Persist native session identity before the first model call."""
        parsed = str(UUID(session_id))
        now = datetime.now(UTC)
        async with AsyncSession(self.engine) as session, session.begin():
            await session.execute(
                pg_insert(NativeSessionRow)
                .values(
                    tenant_id=self.tenant_id,
                    project_key=self.project_key,
                    session_id=parsed,
                    next_sequence=1,
                    updated_at=now,
                )
                .on_conflict_do_nothing()
            )

    def _parts(self, key: SessionKey | SessionListSubkeysKey) -> tuple[str, str]:
        if key["project_key"] != self.project_key:
            raise PermissionError("Session project scope does not match the authorized tenant scope")
        session_id = str(UUID(key["session_id"]))
        native_key = cast(SessionKey, key)
        if "subpath" in native_key and not native_key["subpath"]:
            raise ValueError("Main transcript must omit subpath")
        return session_id, native_key.get("subpath", "")

    def _session_scope(self, session_id: str):
        return (
            NativeSessionRow.tenant_id == self.tenant_id,
            NativeSessionRow.project_key == self.project_key,
            NativeSessionRow.session_id == session_id,
        )

    def _entry_scope(self, session_id: str, subpath: str):
        return (
            NativeEntryRow.tenant_id == self.tenant_id,
            NativeEntryRow.project_key == self.project_key,
            NativeEntryRow.session_id == session_id,
            NativeEntryRow.subpath == subpath,
        )

    async def append(self, key: SessionKey, entries: list[SessionStoreEntry]) -> None:
        session_id, subpath = self._parts(key)
        if not entries:
            return
        payloads: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry.get("type"), str) or not entry["type"]:
                raise ValueError("Every native entry requires a type")
            payload = dict(entry)
            json.dumps(payload, allow_nan=False)
            if entry.get("uuid") is not None and not isinstance(entry.get("uuid"), str):
                raise ValueError("Native entry UUID must be a string")
            payloads.append(payload)

        now = datetime.now(UTC)
        async with AsyncSession(self.engine) as session, session.begin():
            await session.execute(
                pg_insert(NativeSessionRow)
                .values(
                    tenant_id=self.tenant_id,
                    project_key=self.project_key,
                    session_id=session_id,
                    next_sequence=1,
                    updated_at=now,
                )
                .on_conflict_do_nothing()
            )
            native = await session.scalar(
                select(NativeSessionRow).where(*self._session_scope(session_id)).with_for_update()
            )
            assert native is not None
            for payload in payloads:
                entry_uuid = payload.get("uuid")
                if entry_uuid is not None:
                    existing = await session.scalar(
                        select(NativeEntryRow).where(
                            *self._entry_scope(session_id, subpath),
                            NativeEntryRow.entry_uuid == entry_uuid,
                        )
                    )
                    if existing is not None:
                        # A later mirror frame may carry metadata that the direct
                        # SDK-message commit did not expose; preserve one row.
                        existing.payload = _merge_native_payload(existing.payload, payload)
                        existing.committed_at = now
                        continue
                session.add(NativeEntryRow(
                    tenant_id=self.tenant_id,
                    project_key=self.project_key,
                    session_id=session_id,
                    subpath=subpath,
                    sequence=native.next_sequence,
                    entry_uuid=entry_uuid,
                    payload=payload,
                    committed_at=now,
                ))
                native.next_sequence += 1
            native.updated_at = now

    async def load(self, key: SessionKey) -> list[SessionStoreEntry] | None:
        session_id, subpath = self._parts(key)
        async with AsyncSession(self.engine) as session:
            exists = await session.scalar(
                select(NativeSessionRow.session_id).where(*self._session_scope(session_id))
            )
            if exists is None:
                return None
            rows = await session.scalars(
                select(NativeEntryRow)
                .where(*self._entry_scope(session_id, subpath))
                .order_by(NativeEntryRow.sequence)
            )
            return [cast(SessionStoreEntry, dict(row.payload)) for row in rows]

    async def list_subkeys(self, key: SessionListSubkeysKey) -> list[str]:
        session_id, _ = self._parts(key)
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(NativeEntryRow.subpath)
                .where(
                    NativeEntryRow.tenant_id == self.tenant_id,
                    NativeEntryRow.project_key == self.project_key,
                    NativeEntryRow.session_id == session_id,
                    NativeEntryRow.subpath != "",
                )
                .distinct()
                .order_by(NativeEntryRow.subpath)
            )
            return list(rows)

    async def list_sessions(self, project_key: str) -> list[SessionStoreListEntry]:
        if project_key != self.project_key:
            raise PermissionError("Session project scope does not match the authorized tenant scope")
        async with AsyncSession(self.engine) as session:
            rows = await session.scalars(
                select(NativeSessionRow)
                .where(
                    NativeSessionRow.tenant_id == self.tenant_id,
                    NativeSessionRow.project_key == project_key,
                )
                .order_by(NativeSessionRow.updated_at.desc())
            )
            return [
                {
                    "session_id": row.session_id,
                    "mtime": int(row.updated_at.timestamp() * 1000),
                }
                for row in rows
            ]

    async def _wait_for(self, statement: str, params: dict[str, str], timeout: float) -> None:
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            async with AsyncSession(self.engine) as session:
                found = await session.scalar(text(statement), params)
            if found is not None:
                return
            if asyncio.get_running_loop().time() >= deadline:
                raise HarnessError(
                    "EXECUTION_UNKNOWN",
                    "Native transcript commit is unavailable",
                    500,
                )
            await asyncio.sleep(0.02)

    async def wait_for_tool_use(self, session_id: str, tool_use_id: str, *, timeout: float = 10.0) -> None:
        self._parts({"project_key": self.project_key, "session_id": session_id})
        if not tool_use_id:
            raise ValueError("tool_use_id is required")
        await self._wait_for(
            """
            SELECT id FROM native_session_entries
            WHERE tenant_id = :tenant_id AND project_key = :project_key AND session_id = :session_id
              AND jsonb_path_exists(
                  payload,
                  '$.message.content[*].id ? (@ == $tool_id)',
                  jsonb_build_object('tool_id', CAST(:tool_id AS TEXT))
              )
            LIMIT 1
            """,
            {
                "tenant_id": self.tenant_id,
                "project_key": self.project_key,
                "session_id": session_id,
                "tool_id": tool_use_id,
            },
            timeout,
        )

    async def wait_for_uuid(self, session_id: str, entry_uuid: str, *, timeout: float = 10.0) -> None:
        self._parts({"project_key": self.project_key, "session_id": session_id})
        if not entry_uuid:
            raise ValueError("entry_uuid is required")
        await self._wait_for(
            """
            SELECT id FROM native_session_entries
            WHERE tenant_id = :tenant_id AND project_key = :project_key AND session_id = :session_id
              AND entry_uuid = :entry_uuid
            LIMIT 1
            """,
            {
                "tenant_id": self.tenant_id,
                "project_key": self.project_key,
                "session_id": session_id,
                "entry_uuid": entry_uuid,
            },
            timeout,
        )

    async def delete(self, key: SessionKey) -> None:
        session_id, subpath = self._parts(key)
        async with AsyncSession(self.engine) as session, session.begin():
            if subpath:
                await session.execute(delete(NativeEntryRow).where(*self._entry_scope(session_id, subpath)))
            else:
                await session.execute(delete(NativeSessionRow).where(*self._session_scope(session_id)))

    async def close(self) -> None:
        await self.engine.dispose()
