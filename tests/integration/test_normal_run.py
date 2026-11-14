import pytest
from agui_harness.domain import RunStatus


@pytest.mark.asyncio
async def test_start_prompt_creates_thread_and_run(run_service, store):
    from tests.factories import normal_request
    run = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    assert run.status == RunStatus.QUEUED

    thread = await store.get_thread(run.thread_id)
    assert thread is not None
    assert thread.user_id == "alice"


@pytest.mark.asyncio
async def test_idempotency_same_hash_returns_existing_run(run_service):
    from tests.factories import normal_request
    run1 = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    run2 = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    assert run1.id == run2.id


@pytest.mark.asyncio
async def test_idempotency_different_hash_raises_409(run_service):
    from tests.factories import normal_request
    from agui_harness.errors import HarnessError
    await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    with pytest.raises(HarnessError) as excinfo:
        await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h2")
    assert excinfo.value.http_status == 409


@pytest.mark.asyncio
async def test_stream_requires_ownership(run_service):
    from tests.factories import normal_request
    from agui_harness.errors import HarnessError
    run = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    with pytest.raises(HarnessError) as excinfo:
        async for _ in run_service.stream(run, "bob"):
            pass
    assert excinfo.value.http_status == 403
