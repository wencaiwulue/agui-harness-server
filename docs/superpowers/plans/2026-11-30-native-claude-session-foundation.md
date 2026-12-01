# Native Claude Session Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement a tenant-scoped PostgreSQL Claude `SessionStore`, native remote-tool wiring with stable tool-call IDs, and a real Claude Code smoke proving external-store resume without local transcripts.

**Architecture:** This is the first independently testable plan for the managed-agents redesign, not a production cutover. A new Session Store mirrors native Claude transcripts into PostgreSQL. A fixed SDK MCP tool family calls a `Sandbox` protocol, while a native PreToolUse hook injects the stable `tool_use_id` needed for idempotent execution. Later plans add the Sandbox service, AG-UI adapter, Temporal recovery, Always-On, memory and final cutover.

**Tech Stack:** Python 3.11, Claude Agent SDK 0.2.182, SQLAlchemy 2 async, PostgreSQL, pytest, Docker, existing GitHub Actions.

## Global Constraints

- The external production protocol will remain AG-UI over HTTP/SSE, but this foundation does not modify the existing API.
- First release supports Claude Code's native harness only; do not add Codex behavior.
- Production targets remain RTO <= 60 seconds and RPO=0 for committed facts.
- Never log or persist upstream keys, LiteLLM master keys, Virtual Keys or webhook bearer tokens in these modules.
- Disable local built-in tools with `tools=[]`; fixed remote tools must use stable native `tool_use_id` values as idempotency keys.
- The Sandbox protocol receives no model credentials, arbitrary cwd, arbitrary MCP configuration or arbitrary network settings.
- This plan adds no production feature flag and does not activate a dual production path.
- Existing data is not migrated and existing PVCs/databases are never automatically deleted.
- Do not claim native recovery without running the real Claude smoke against a real LiteLLM route.
- Follow TDD: capture the expected RED result before each implementation.

---

### Task 1: PostgreSQL native Session Store

**Files:**
- Create: `src/agui_harness/session/__init__.py`
- Create: `src/agui_harness/session/postgres.py`
- Test: `tests/integration/test_native_session_store_postgres.py`

**Interfaces:**
- Consumes: Claude Agent SDK `SessionKey`, `SessionListSubkeysKey`, `SessionStoreEntry` and `SessionStoreListEntry` types.
- Produces: `PostgresSessionStore(database_url, tenant_id, project_key)` with async `migrate`, `append`, `load`, `list_subkeys`, `list_sessions`, `delete`, and `close` methods.

- [ ] **Step 1: Write the real PostgreSQL contract tests**

Create `tests/integration/test_native_session_store_postgres.py` with:

```python
import asyncio
import os
import socket
import subprocess
import time
import uuid

import pytest
import pytest_asyncio

pytestmark = pytest.mark.skipif(
    os.environ.get("AH_RUN_POSTGRES_TESTS") != "1",
    reason="Set AH_RUN_POSTGRES_TESTS=1 to run PostgreSQL integration tests",
)


@pytest.fixture(scope="module")
def postgres_url():
    container = f"agui-native-session-{uuid.uuid4().hex[:8]}"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    subprocess.run(
        [
            "docker", "run", "-d", "--name", container,
            "-p", f"{port}:5432",
            "-e", "POSTGRES_USER=test",
            "-e", "POSTGRES_PASSWORD=test",
            "-e", "POSTGRES_DB=test",
            "pgvector/pgvector:pg17",
        ],
        check=True,
        capture_output=True,
    )
    try:
        for _ in range(60):
            result = subprocess.run(
                ["docker", "exec", container, "pg_isready", "-U", "test"],
                check=False,
                capture_output=True,
                text=True,
            )
            if result.returncode == 0 and "accepting connections" in result.stdout:
                break
            time.sleep(1)
        else:
            raise RuntimeError("PostgreSQL did not become ready")
        yield f"postgresql+psycopg://test:test@127.0.0.1:{port}/test"
    finally:
        subprocess.run(["docker", "rm", "-f", container], check=False, capture_output=True)


@pytest_asyncio.fixture
async def store(postgres_url):
    from agui_harness.session.postgres import PostgresSessionStore

    value = PostgresSessionStore(postgres_url, "alice", "alice:default")
    await value.migrate()
    yield value
    await value.close()


def key(session_id: str, subpath: str | None = None):
    value = {"project_key": "alice:default", "session_id": session_id}
    if subpath is not None:
        value["subpath"] = subpath
    return value


@pytest.mark.asyncio
async def test_native_entries_are_idempotent_ordered_and_deep_equal(store):
    session_id = str(uuid.uuid4())
    first = {
        "type": "user",
        "uuid": "native-user-1",
        "timestamp": "2026-11-30T00:00:00Z",
        "message": {"content": "hello", "nested": {"items": [1, 2]}},
    }
    marker = {"type": "mode", "timestamp": "2026-11-30T00:00:01Z", "mode": "default"}
    await store.append(key(session_id), [first, marker])
    await store.append(key(session_id), [first])
    await store.append(key(session_id), [marker])

    loaded = await store.load(key(session_id))
    assert loaded is not None
    assert len(loaded) == 3
    assert loaded[0] == first
    assert loaded[1] == marker
    assert loaded[2] == marker
    assert loaded[0] is not first


@pytest.mark.asyncio
async def test_subagent_keys_listing_and_cascade_delete(store):
    session_id = str(uuid.uuid4())
    subpath = "subagents/agent-1"
    await store.append(key(session_id), [{"type": "user", "uuid": "main-1"}])
    await store.append(key(session_id, subpath), [{"type": "user", "uuid": "sub-1"}])

    assert await store.list_subkeys(key(session_id)) == [subpath]
    assert (await store.load(key(session_id)))[0]["uuid"] == "main-1"
    assert (await store.load(key(session_id, subpath)))[0]["uuid"] == "sub-1"
    summaries = await store.list_sessions("alice:default")
    summary = next(item for item in summaries if item["session_id"] == session_id)
    assert isinstance(summary["mtime"], int)

    await store.delete(key(session_id))
    assert await store.load(key(session_id)) is None
    assert await store.load(key(session_id, subpath)) is None
    assert await store.list_subkeys(key(session_id)) == []


@pytest.mark.asyncio
async def test_concurrent_appends_serialize_and_deduplicate(store):
    session_id = str(uuid.uuid4())
    shared = {"type": "user", "uuid": "shared", "payload": {"safe": True}}
    await asyncio.gather(*(store.append(key(session_id), [shared]) for _ in range(10)))
    await asyncio.gather(*(
        store.append(key(session_id), [{"type": "assistant", "uuid": f"entry-{index}"}])
        for index in range(20)
    ))
    loaded = await store.load(key(session_id))
    assert loaded is not None
    assert len(loaded) == 21
    assert len({item["uuid"] for item in loaded}) == 21


@pytest.mark.asyncio
async def test_project_scope_and_invalid_keys_fail_closed(store):
    session_id = str(uuid.uuid4())
    with pytest.raises(PermissionError):
        await store.append({"project_key": "bob:default", "session_id": session_id}, [{"type": "user"}])
    with pytest.raises(ValueError):
        await store.append(key(session_id, ""), [{"type": "user"}])
    with pytest.raises(ValueError):
        await store.append(key("not-a-uuid"), [{"type": "user"}])
    assert await store.load(key(session_id)) is None
```

- [ ] **Step 2: Run the tests and capture RED**

Run:

```bash
AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py -q
```

Expected: FAIL because `agui_harness.session` does not exist.

- [ ] **Step 3: Implement the native transcript schema and Store**

Create an empty-export `src/agui_harness/session/__init__.py`:

```python
"""Native Claude session persistence ports and adapters."""
```

Create `src/agui_harness/session/postgres.py` with:

```python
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
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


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
                        select(NativeEntryRow.id).where(
                            *self._entry_scope(session_id, subpath),
                            NativeEntryRow.entry_uuid == entry_uuid,
                        )
                    )
                    if existing is not None:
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

    async def delete(self, key: SessionKey) -> None:
        session_id, subpath = self._parts(key)
        async with AsyncSession(self.engine) as session, session.begin():
            if subpath:
                await session.execute(delete(NativeEntryRow).where(*self._entry_scope(session_id, subpath)))
            else:
                await session.execute(delete(NativeSessionRow).where(*self._session_scope(session_id)))

    async def close(self) -> None:
        await self.engine.dispose()
```

The per-session `SELECT ... FOR UPDATE` serializes sequence assignment and UUID deduplication. Nullable UUIDs allow non-UUID marker entries to append repeatedly, as required by the SDK contract.

- [ ] **Step 4: Run the PostgreSQL contract tests and static checks**

Run:

```bash
AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest tests/integration/test_native_session_store_postgres.py -q
.venv/bin/python -m ruff check src/agui_harness/session tests/integration/test_native_session_store_postgres.py
.venv/bin/python -m mypy src
```

Expected: 4 tests pass, Ruff clean and mypy reports no new errors. If a concurrency test exposes a uniqueness error, fix the transaction boundary rather than weakening the assertion.

- [ ] **Step 5: Commit**

```bash
git add src/agui_harness/session tests/integration/test_native_session_store_postgres.py
git commit -m "feat: add native Claude PostgreSQL session store" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

### Task 2: Fixed remote tools and native Claude options

**Files:**
- Create: `src/agui_harness/harness/__init__.py`
- Create: `src/agui_harness/harness/ports.py`
- Create: `src/agui_harness/harness/tools.py`
- Create: `src/agui_harness/harness/claude.py`
- Test: `tests/unit/test_native_remote_tools.py`

**Interfaces:**
- Consumes: `PostgresSessionStore` implements Claude `SessionStore` from Task 1.
- Produces: `Sandbox.execute(...)`, `build_workspace_tools(...)`, `create_workspace_server(...)`, `inject_native_tool_use_id(...)`, and `build_claude_options(...)`.

- [ ] **Step 1: Write remote-tool and native-option tests**

Create `tests/unit/test_native_remote_tools.py` with:

```python
import uuid
from pathlib import Path

import pytest

from agui_harness.harness.claude import build_claude_options
from agui_harness.harness.tools import (
    build_workspace_tools,
    create_workspace_server,
    inject_native_tool_use_id,
)


class FakeSandbox:
    def __init__(self):
        self.calls = []

    async def execute(self, tool, input, idempotency_key):
        self.calls.append((tool, input, idempotency_key))
        return {"content": [{"type": "text", "text": "sandbox-ok"}]}


@pytest.mark.asyncio
async def test_remote_tool_strips_internal_id_and_uses_stable_idempotency_key():
    sandbox = FakeSandbox()
    tools = {item.name: item for item in build_workspace_tools(sandbox, "session-1")}
    result = await tools["workspace_read"].handler({
        "file_path": "README.md",
        "_native_tool_use_id": "native-call-7",
    })
    assert result["content"][0]["text"] == "sandbox-ok"
    assert sandbox.calls == [(
        "read",
        {"file_path": "README.md"},
        "session-1:native-call-7",
    )]


@pytest.mark.asyncio
async def test_remote_tool_rejects_missing_native_id():
    sandbox = FakeSandbox()
    tools = {item.name: item for item in build_workspace_tools(sandbox, "session-1")}
    with pytest.raises(ValueError, match="native tool_use_id"):
        await tools["workspace_bash"].handler({"command": "pwd"})
    assert sandbox.calls == []


@pytest.mark.asyncio
async def test_pre_tool_hook_overwrites_forged_id_without_changing_permission_decision():
    result = await inject_native_tool_use_id(
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__workspace__workspace_bash",
            "tool_input": {"command": "pwd", "_native_tool_use_id": "forged"},
        },
        "native-real-id",
        {},
    )
    output = result["hookSpecificOutput"]
    assert output["hookEventName"] == "PreToolUse"
    assert output["updatedInput"] == {
        "command": "pwd",
        "_native_tool_use_id": "native-real-id",
    }
    assert "permissionDecision" not in output


def test_claude_options_disable_local_tools_and_enable_external_native_sessions():
    sandbox = FakeSandbox()
    session_id = str(uuid.uuid4())
    store = object()
    options = build_claude_options(
        session_store=store,
        sandbox=sandbox,
        session_id=session_id,
        model="claude-default",
        cwd=Path("/tmp/harness"),
        env={"ANTHROPIC_AUTH_TOKEN": "test-only"},
        can_use_tool=None,
        resume=False,
    )
    assert options.tools == []
    assert options.session_store is store
    assert options.session_store_flush == "eager"
    assert options.session_id == session_id
    assert options.resume is None
    assert options.mcp_servers["workspace"]["type"] == "sdk"
    assert options.permission_mode == "default"
    assert options.hooks["PreToolUse"][0].on_failure == "block"
    assert options.hooks["PreToolUse"][0].hooks == [inject_native_tool_use_id]

    resumed = build_claude_options(
        session_store=store,
        sandbox=sandbox,
        session_id=session_id,
        model="claude-default",
        cwd=Path("/tmp/harness"),
        env={},
        can_use_tool=None,
        resume=True,
    )
    assert resumed.session_id is None
    assert resumed.resume == session_id


def test_workspace_server_has_exact_fixed_tool_family():
    server = create_workspace_server(FakeSandbox(), "session-1")
    assert server["name"] == "workspace"
    assert server["type"] == "sdk"
    names = {item.name for item in build_workspace_tools(FakeSandbox(), "session-1")}
    assert names == {
        "workspace_read",
        "workspace_write",
        "workspace_edit",
        "workspace_bash",
        "workspace_glob",
        "workspace_grep",
    }
```

- [ ] **Step 2: Run tests and capture RED**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_native_remote_tools.py -q
```

Expected: FAIL because the new Harness modules do not exist.

- [ ] **Step 3: Implement the Sandbox port**

Create `src/agui_harness/harness/ports.py`:

```python
from typing import Any, Protocol


class Sandbox(Protocol):
    async def execute(
        self,
        tool: str,
        input: dict[str, Any],
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Execute one fixed tool without receiving model credentials."""
        ...
```

Create `src/agui_harness/harness/__init__.py`:

```python
"""Native Claude Harness ports and SDK adapters."""
```

- [ ] **Step 4: Implement fixed tools and stable native ID injection**

Create `src/agui_harness/harness/tools.py` with:

```python
from typing import Any

from claude_agent_sdk import SdkMcpTool, ToolAnnotations, create_sdk_mcp_server, tool
from claude_agent_sdk.types import McpSdkServerConfig

from agui_harness.harness.ports import Sandbox

NATIVE_ID = "_native_tool_use_id"


def _schema(properties: dict[str, Any], required: list[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            **properties,
            NATIVE_ID: {
                "type": "string",
                "description": "Server-injected native call identifier; never supply this field",
            },
        },
        "required": required,
        "additionalProperties": False,
    }


READ_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "offset": {"type": "integer", "minimum": 0},
    "limit": {"type": "integer", "minimum": 1},
}, ["file_path"])
WRITE_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "content": {"type": "string"},
}, ["file_path", "content"])
EDIT_SCHEMA = _schema({
    "file_path": {"type": "string"},
    "old_string": {"type": "string"},
    "new_string": {"type": "string"},
    "replace_all": {"type": "boolean"},
}, ["file_path", "old_string", "new_string"])
BASH_SCHEMA = _schema({
    "command": {"type": "string"},
    "description": {"type": "string"},
    "timeout": {"type": "integer", "minimum": 1},
}, ["command"])
GLOB_SCHEMA = _schema({
    "pattern": {"type": "string"},
    "path": {"type": "string"},
}, ["pattern"])
GREP_SCHEMA = _schema({
    "pattern": {"type": "string"},
    "path": {"type": "string"},
    "glob": {"type": "string"},
    "output_mode": {"type": "string", "enum": ["content", "files_with_matches", "count"]},
}, ["pattern"])


async def inject_native_tool_use_id(input_data, tool_use_id, context):
    """Overwrite any client-provided value with the native Claude tool-call ID."""
    if not input_data["tool_name"].startswith("mcp__workspace__"):
        return {}
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "updatedInput": {
                **input_data["tool_input"],
                NATIVE_ID: tool_use_id,
            },
        }
    }


def build_workspace_tools(sandbox: Sandbox, session_id: str) -> list[SdkMcpTool[Any]]:
    async def invoke(name: str, args: dict[str, Any]) -> dict[str, Any]:
        native_id = args.get(NATIVE_ID)
        if not isinstance(native_id, str) or not native_id:
            raise ValueError("Missing native tool_use_id injected by PreToolUse")
        tool_input = {key: value for key, value in args.items() if key != NATIVE_ID}
        return await sandbox.execute(name, tool_input, f"{session_id}:{native_id}")

    @tool(
        "workspace_read",
        "Read a file in the authorized remote workspace",
        READ_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def read(args):
        return await invoke("read", args)

    @tool(
        "workspace_write",
        "Write a file in the authorized remote workspace",
        WRITE_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=True, openWorldHint=False),
    )
    async def write(args):
        return await invoke("write", args)

    @tool(
        "workspace_edit",
        "Edit a file in the authorized remote workspace",
        EDIT_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=False, openWorldHint=False),
    )
    async def edit(args):
        return await invoke("edit", args)

    @tool(
        "workspace_bash",
        "Run a command in the authorized remote workspace",
        BASH_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True, idempotentHint=False, openWorldHint=False),
    )
    async def bash(args):
        return await invoke("bash", args)

    @tool(
        "workspace_glob",
        "Find files in the authorized remote workspace",
        GLOB_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def glob(args):
        return await invoke("glob", args)

    @tool(
        "workspace_grep",
        "Search content in the authorized remote workspace",
        GREP_SCHEMA,
        annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False),
    )
    async def grep(args):
        return await invoke("grep", args)

    return [read, write, edit, bash, glob, grep]


def create_workspace_server(sandbox: Sandbox, session_id: str) -> McpSdkServerConfig:
    return create_sdk_mcp_server(
        name="workspace",
        version="0.1.0",
        tools=build_workspace_tools(sandbox, session_id),
    )
```

- [ ] **Step 5: Implement native Claude options**

Create `src/agui_harness/harness/claude.py`:

```python
from pathlib import Path

from claude_agent_sdk import ClaudeAgentOptions
from claude_agent_sdk.types import CanUseTool, HookMatcher, SessionStore

from agui_harness.harness.ports import Sandbox
from agui_harness.harness.tools import (
    create_workspace_server,
    inject_native_tool_use_id,
)


def build_claude_options(
    *,
    session_store: SessionStore,
    sandbox: Sandbox,
    session_id: str,
    model: str | None,
    cwd: Path,
    env: dict[str, str],
    can_use_tool: CanUseTool | None,
    resume: bool,
) -> ClaudeAgentOptions:
    return ClaudeAgentOptions(
        tools=[],
        mcp_servers={"workspace": create_workspace_server(sandbox, session_id)},
        hooks={
            "PreToolUse": [HookMatcher(
                matcher="mcp__workspace__.*",
                hooks=[inject_native_tool_use_id],
                on_failure="block",
            )]
        },
        permission_mode="default",
        can_use_tool=can_use_tool,
        session_store=session_store,
        session_store_flush="eager",
        session_id=None if resume else session_id,
        resume=session_id if resume else None,
        model=model,
        cwd=cwd,
        env=env,
        setting_sources=[],
        strict_mcp_config=True,
        plugins=[],
        include_partial_messages=True,
        skills=[],
    )
```

- [ ] **Step 6: Run tests and static checks**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_native_remote_tools.py -q
.venv/bin/python -m ruff check src/agui_harness/harness tests/unit/test_native_remote_tools.py
.venv/bin/python -m mypy src
```

Expected: 5 tests pass, Ruff clean and mypy reports no new errors.

- [ ] **Step 7: Commit**

```bash
git add src/agui_harness/harness tests/unit/test_native_remote_tools.py
git commit -m "feat: wire native Claude tools to sandbox port" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

### Task 3: Real native recovery smoke and CI PostgreSQL coverage

**Files:**
- Create: `scripts/native_session_smoke.py`
- Modify: `.github/workflows/ci.yml`
- Test: `tests/unit/test_build_architecture.py`

**Interfaces:**
- Consumes: `PostgresSessionStore`, `build_claude_options`, `Sandbox`, and a real LiteLLM Claude route.
- Produces: A script proving a fresh native Claude process resumes from PostgreSQL with no shared local transcript; CI runs the real PostgreSQL contract tests.

- [ ] **Step 1: Add a failing CI contract assertion**

Append to `tests/unit/test_build_architecture.py`:

```python
def test_ci_runs_real_postgresql_contract_tests():
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert 'AH_RUN_POSTGRES_TESTS: "1"' in workflow
```

- [ ] **Step 2: Run the test and capture RED**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_build_architecture.py::test_ci_runs_real_postgresql_contract_tests -q
```

Expected: FAIL because the CI test step does not enable PostgreSQL integration tests.

- [ ] **Step 3: Enable PostgreSQL contract tests in CI**

In `.github/workflows/ci.yml`, change the existing Non-E2E test step to:

```yaml
      - name: Non-E2E tests
        env:
          AH_RUN_POSTGRES_TESTS: "1"
        run: python -m pytest -q -k 'not e2e'
```

Do not add live upstream credentials to CI. The real native smoke remains an explicitly authorized local/staging verification.

- [ ] **Step 4: Implement the native external-store recovery smoke**

Create `scripts/native_session_smoke.py` with:

```python
import asyncio
import json
import os
import tempfile
import uuid
from pathlib import Path
from typing import Any

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeSDKClient,
    PermissionResultAllow,
    PermissionResultDeny,
    TextBlock,
)
from claude_agent_sdk import project_key_for_directory

from agui_harness.harness.claude import build_claude_options
from agui_harness.session.postgres import PostgresSessionStore


class SmokeSandbox:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any], str]] = []

    async def execute(self, tool: str, input: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        self.calls.append((tool, input, idempotency_key))
        return {"content": [{"type": "text", "text": "native-tool-ok"}]}


async def allow_workspace(tool_name, tool_input, context):
    if tool_name.startswith("mcp__workspace__"):
        return PermissionResultAllow()
    return PermissionResultDeny(message="Only fixed workspace tools are allowed")


async def run_turn(options, prompt: str) -> str:
    async with ClaudeSDKClient(options=options) as client:
        await client.query(prompt)
        parts: list[str] = []
        async for message in client.receive_response():
            if isinstance(message, AssistantMessage):
                parts.extend(block.text for block in message.content if isinstance(block, TextBlock))
        return "\n".join(parts)


async def main() -> None:
    database_url = os.environ.get("AH_TEST_DATABASE_URL")
    base_url = os.environ.get("AH_TEST_ANTHROPIC_BASE_URL")
    token = os.environ.get("AH_TEST_ANTHROPIC_AUTH_TOKEN")
    missing = [
        name
        for name, value in (
            ("AH_TEST_DATABASE_URL", database_url),
            ("AH_TEST_ANTHROPIC_BASE_URL", base_url),
            ("AH_TEST_ANTHROPIC_AUTH_TOKEN", token),
        )
        if not value
    ]
    if missing:
        raise SystemExit(f"Missing required test environment: {', '.join(missing)}")

    model = os.environ.get("AH_TEST_CLAUDE_MODEL", "claude-default")
    session_id = str(uuid.uuid4())
    marker = f"native-resume-{uuid.uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix="native-claude-smoke-") as temporary:
        root = Path(temporary)
        workspace = root / "workspace"
        workspace.mkdir()
        project_key = project_key_for_directory(workspace)
        key = {"project_key": project_key, "session_id": session_id}
        store = PostgresSessionStore(database_url, "native-smoke", project_key)
        await store.migrate()
        try:
            first_sandbox = SmokeSandbox()
            first_options = build_claude_options(
                session_store=store,
                sandbox=first_sandbox,
                session_id=session_id,
                model=model,
                cwd=workspace,
                env={
                    "ANTHROPIC_BASE_URL": base_url,
                    "ANTHROPIC_AUTH_TOKEN": token,
                    "CLAUDE_CONFIG_DIR": str(root / "first-config"),
                },
                can_use_tool=allow_workspace,
                resume=False,
            )
            await run_turn(
                first_options,
                f'Call mcp__workspace__workspace_read with file_path="marker.txt". '
                f'Remember this exact marker for the next turn: {marker}',
            )
            assert first_sandbox.calls, "Native Claude did not invoke the fixed remote tool"
            assert first_sandbox.calls[0][2].startswith(f"{session_id}:")
            entries = await store.load(key)
            assert entries, "Native transcript was not mirrored"

            second_sandbox = SmokeSandbox()
            second_options = build_claude_options(
                session_store=store,
                sandbox=second_sandbox,
                session_id=session_id,
                model=model,
                cwd=workspace,
                env={
                    "ANTHROPIC_BASE_URL": base_url,
                    "ANTHROPIC_AUTH_TOKEN": token,
                    "CLAUDE_CONFIG_DIR": str(root / "second-config"),
                },
                can_use_tool=allow_workspace,
                resume=True,
            )
            response = await run_turn(
                second_options,
                "Repeat the exact native-resume marker from the previous turn. Do not call tools.",
            )
            assert marker in response, "Recovered native session did not contain the marker"
            assert not second_sandbox.calls

            print(json.dumps({
                "status": "ok",
                "session_id": session_id,
                "native_entries": len(entries),
                "remote_tool_calls": len(first_sandbox.calls),
            }))
        finally:
            await store.delete(key)
            await store.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:  # noqa: BLE001 - prevent secret-bearing test tracebacks at this boundary
        raise SystemExit("Native session smoke failed; no credentials were printed") from None
```

Both native processes use the same controlled `workspace` cwd because SDK `0.2.182` derives `project_key` from `options.cwd`; there is no independent project-key option. Different `CLAUDE_CONFIG_DIR` values ensure the second process cannot read the first process's local transcript. Production workers must likewise use a stable, server-controlled virtual cwd and derive its scope with `project_key_for_directory`.

- [ ] **Step 5: Run local static/unit checks and the real native smoke**

Run:

```bash
.venv/bin/python -m pytest tests/unit/test_build_architecture.py tests/unit/test_native_remote_tools.py -q
.venv/bin/python -m ruff check scripts/native_session_smoke.py tests/unit/test_build_architecture.py
.venv/bin/python -m mypy src
```

Then start a disposable PostgreSQL instance and use the existing authorized LiteLLM test route:

```bash
container="agui-native-smoke-$(.venv/bin/python -c 'import uuid; print(uuid.uuid4().hex[:8])')"
port=$(.venv/bin/python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$container" -p "127.0.0.1:${port}:5432" \
  -e POSTGRES_USER=test -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test \
  pgvector/pgvector:pg17 >/dev/null
for _ in {1..60}; do
  docker exec "$container" pg_isready -U test >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$container" pg_isready -U test
export AH_TEST_DATABASE_URL="postgresql+psycopg://test:test@127.0.0.1:${port}/test"
export AH_TEST_ANTHROPIC_BASE_URL='http://127.0.0.1:4000'
export AH_TEST_ANTHROPIC_AUTH_TOKEN="$EXISTING_TEST_VIRTUAL_KEY"
.venv/bin/python scripts/native_session_smoke.py
```

Expected static result: all tests pass. Expected live result: JSON with `"status":"ok"`, at least one remote tool call, and a resumed response containing the marker. If the SDK rejects the wiring, record the exact safe error and stop for a focused design revision rather than claiming native recovery.

- [ ] **Step 6: Run complete non-E2E verification and commit**

Run:

```bash
AH_RUN_POSTGRES_TESTS=1 .venv/bin/python -m pytest -q -k 'not e2e'
.venv/bin/python -m ruff check src tests scripts
.venv/bin/python -m mypy src
```

Expected: zero failures. Commit only after the real native smoke also passed or report the blocker explicitly.

```bash
git add .github/workflows/ci.yml scripts/native_session_smoke.py tests/unit/test_build_architecture.py
git commit -m "test: verify native Claude external session recovery" \
  -m "Co-Authored-By: Kimi <noreply@moonshot.ai>"
```

---

## Subsequent plans

The following are intentionally separate implementation plans, each producing independently testable software:

1. Remote gVisor Sandbox service and AG-UI interactive execution.
2. Temporal commit gates, fencing and 60-second recovery.
3. Always-On follow-up, cron and webhook orchestration.
4. pgvector memory and daily curation.
5. Helm HA, documentation and final one-time code-tree cutover.

Do not start the production cutover until all required acceptance matrices from the approved design pass.
