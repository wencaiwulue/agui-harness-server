import pytest
from agui_harness.domain import Engine, RunKind
from agui_harness.errors import HarnessError
from agui_harness.store.sqlite import SQLiteStore


@pytest.mark.asyncio
async def test_run_idempotency_and_event_sequence(tmp_path):
    store = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await store.migrate()
    thread = await store.create_thread("t1", "alice", "w1", Engine.CLAUDE_CODE, None)
    run = await store.create_run("r1", thread.id, RunKind.PROMPT, "hash-1")
    with pytest.raises(HarnessError) as error:
        await store.create_run("r1", thread.id, RunKind.PROMPT, "hash-2")
    assert error.value.http_status == 409
    first = await store.append_event(run, "RUN_STARTED", {"type": "RUN_STARTED"})
    second = await store.append_event(run, "RUN_FINISHED", {"type": "RUN_FINISHED"})
    assert (first.seq, second.seq) == (1, 2)
    assert len(await store.list_events(thread.id, after=1)) == 1
