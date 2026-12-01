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
async def test_commit_gate_waits_for_native_tool_use(store):
    from agui_harness.errors import HarnessError

    session_id = str(uuid.uuid4())
    waiting = asyncio.create_task(store.wait_for_tool_use(session_id, "tool-1", timeout=5))
    await asyncio.sleep(0.05)
    assert not waiting.done()
    await store.append(key(session_id), [{
        "type": "assistant",
        "uuid": "assistant-1",
        "message": {"content": [{"type": "tool_use", "id": "tool-1"}]},
    }])
    await waiting
    await store.wait_for_uuid(session_id, "assistant-1", timeout=1)
    with pytest.raises(HarnessError) as error:
        await store.wait_for_tool_use(session_id, "missing", timeout=0.01)
    assert error.value.code == "EXECUTION_UNKNOWN"


@pytest.mark.asyncio
async def test_mirror_enriches_direct_entry_with_same_native_uuid(store):
    session_id = str(uuid.uuid4())
    direct_entry = {
        "type": "assistant",
        "uuid": "native-entry",
        "message": {"content": [{"type": "tool_use", "id": "tool-1", "input": {"safe": True}}]},
    }
    mirror_entry = {
        **direct_entry,
        "timestamp": "2026-12-01T00:00:00Z",
        "parentUuid": "parent-entry",
        "message": {
            "content": [
                {"type": "text", "text": "writing"},
                {"type": "tool_use", "id": "tool-1", "input": {"safe": True}},
            ]
        },
    }
    await store.append(key(session_id), [direct_entry])
    await store.append(key(session_id), [mirror_entry])
    loaded = await store.load(key(session_id))
    assert loaded == [mirror_entry]
    await store.append(key(session_id), [direct_entry])
    loaded = await store.load(key(session_id))
    assert loaded == [mirror_entry]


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
