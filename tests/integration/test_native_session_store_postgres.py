import asyncio
import os
import uuid

import pytest
import pytest_asyncio

from agui_harness.domain import ApprovalDecision, RunKind, RunStatus
from agui_harness.errors import HarnessError

pytestmark = pytest.mark.skipif(
    os.environ.get("AH_RUN_POSTGRES_TESTS") != "1",
    reason="Set AH_RUN_POSTGRES_TESTS=1 to run PostgreSQL integration tests",
)


@pytest_asyncio.fixture
async def store(postgres_url):
    from agui_harness.session.postgres import PostgresSessionStore

    value = PostgresSessionStore(postgres_url, "alice", "alice:default")
    await value.migrate()
    yield value
    await value.close()


@pytest_asyncio.fixture
async def state_store(postgres_url):
    from agui_harness.store.postgres import PostgresStore

    value = PostgresStore(postgres_url)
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


@pytest.mark.asyncio
async def test_stale_execution_token_is_rejected(state_store):
    store = state_store
    run = await store.begin_turn("run-1", "thread-1", RunKind.PROMPT, "hash-1")
    first = await store.allocate_execution_token(run.id)
    await store.assert_current_execution(run.id, first)
    second = await store.allocate_execution_token(run.id)
    with pytest.raises(HarnessError) as error:
        await store.assert_current_execution(run.id, first)
    assert error.value.code == "FENCED"
    await store.assert_current_execution(run.id, second)


@pytest.mark.asyncio
async def test_approval_checkpoint_is_visible_as_one_transaction(state_store):
    store = state_store
    run = await store.begin_turn("run-approval", "thread-approval", RunKind.PROMPT, "hash-1")
    token = await store.allocate_execution_token(run.id)
    event = {"type": "RUN_FINISHED", "threadId": run.thread_id, "runId": run.id,
             "outcome": {"type": "interrupt", "interrupts": [{"id": "i1"}]}}
    await store.request_approval(
        run.id, "native-1", "tool-1", "bash", {"command": "pwd"}, True,
        "i1", token, [event],
    )
    interrupted = await store.get_run(run.id)
    assert interrupted.status == RunStatus.INTERRUPTED
    assert interrupted.native_session_ref == "native-1"
    assert (await store.open_interrupts(run.thread_id))[0].id == "i1"
    assert (await store.list_events(run.thread_id))[-1].payload == event


@pytest.mark.asyncio
async def test_resume_resolution_and_turn_creation_are_idempotent(state_store):
    store = state_store
    run = await store.begin_turn("run-approval", "thread-approval", RunKind.PROMPT, "hash-1")
    token = await store.allocate_execution_token(run.id)
    await store.request_approval(
        run.id, "native-1", "tool-1", "bash", {"command": "pwd"}, True, "i1", token, [],
    )
    first = await store.resolve_interrupts_and_create_turn(
        run.thread_id, "run-resume", RunKind.RESUME, "hash-2", token,
        [ApprovalDecision("i1", "resolved", True)],
    )
    second = await store.resolve_interrupts_and_create_turn(
        run.thread_id, "run-resume", RunKind.RESUME, "hash-2", token,
        [ApprovalDecision("i1", "resolved", True)],
    )
    assert first.id == second.id
    assert second.generation == run.generation + 1
    assert await store.open_interrupts(run.thread_id) == []
    assert first.request_hash == "hash-2"
