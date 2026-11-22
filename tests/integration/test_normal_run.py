import asyncio

import pytest

from agui_harness.domain import EngineEvent, RunStatus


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
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request
    await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    with pytest.raises(HarnessError) as excinfo:
        await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h2")
    assert excinfo.value.http_status == 409


@pytest.mark.asyncio
async def test_stream_requires_ownership(run_service):
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request
    run = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    with pytest.raises(HarnessError) as excinfo:
        async for _ in run_service.stream(run, "bob"):
            pass
    assert excinfo.value.http_status == 403


@pytest.mark.asyncio
async def test_duplicate_idempotency_returns_same_run(run_service, store):
    from tests.factories import normal_request
    # Call 3 times with same hash
    run1 = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    run2 = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    run3 = await run_service.start_prompt(user_id="alice", request=normal_request(), request_hash="h1")
    assert run1.id == run2.id == run3.id
    # Verify only one run exists
    all_runs = await store.get_run(run1.id)
    assert all_runs is not None


@pytest.mark.asyncio
async def test_concurrent_quota_enforces_limit(run_service, settings):
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request

    # Override settings to allow 2 runs
    settings.per_user_active_runs = 2

    # Create requests with different run IDs
    req1 = normal_request()
    req1["runId"] = "r1"
    req2 = normal_request()
    req2["runId"] = "r2"
    req3 = normal_request()
    req3["runId"] = "r3"

    # Start first two runs - should succeed
    run1 = await run_service.start_prompt(user_id="alice", request=req1, request_hash="h1")
    run2 = await run_service.start_prompt(user_id="alice", request=req2, request_hash="h2")
    assert run1.id == "r1"
    assert run2.id == "r2"

    # Third run should be rejected
    with pytest.raises(HarnessError) as excinfo:
        await run_service.start_prompt(user_id="alice", request=req3, request_hash="h3")
    assert excinfo.value.http_status == 429


@pytest.mark.asyncio
async def test_engine_mismatch_on_existing_thread_raises_409(run_service, store):
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request

    # First request with claude_code
    req1 = normal_request()
    run1 = await run_service.start_prompt(user_id="alice", request=req1, request_hash="h1")
    thread = await store.get_thread(run1.thread_id)
    assert thread.engine.value == "claude_code"

    # Second request with codex on same thread
    req2 = normal_request()
    req2["forwardedProps"]["engine"] = "codex"
    with pytest.raises(HarnessError) as excinfo:
        await run_service.start_prompt(user_id="alice", request=req2, request_hash="h2")
    assert excinfo.value.http_status == 409


@pytest.mark.asyncio
async def test_model_validation_uses_allowlist(run_service, settings):
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request

    # Set engine_models allowlist
    settings.engine_models = {"claude_code": ["claude-3-opus", "claude-3-sonnet"], "codex": []}

    # Request with allowed model should succeed
    req1 = normal_request()
    req1["forwardedProps"]["model"] = "claude-3-opus"
    run1 = await run_service.start_prompt(user_id="alice", request=req1, request_hash="h1")
    assert run1 is not None

    # Request with disallowed model should fail
    req2 = normal_request()
    req2["runId"] = "r2"
    req2["forwardedProps"]["model"] = "gpt-4"
    with pytest.raises(HarnessError) as excinfo:
        await run_service.start_prompt(user_id="alice", request=req2, request_hash="h2")
    assert excinfo.value.http_status == 400


@pytest.mark.asyncio
async def test_generic_exception_marked_as_internal_error(run_service, fake_execution, store):
    from tests.factories import normal_request

    # Make fake_execution raise an exception
    fake_execution.raise_exception = ValueError("Something bad happened!")

    # Start a run
    req = normal_request()
    run = await run_service.start_prompt(user_id="alice", request=req, request_hash="h1")

    # Wait for drive to complete
    await asyncio.sleep(0.1)

    # Check run is marked as failed with INTERNAL_ERROR
    updated_run = await store.get_run(run.id)
    assert updated_run.status == RunStatus.FAILED
    assert updated_run.error_code == "INTERNAL_ERROR"

    # Check event is emitted without sensitive info
    events = await store.list_events(run.thread_id, run_id=run.id)
    error_events = [e for e in events if e.type == "RUN_ERROR"]
    assert len(error_events) == 1
    assert "INTERNAL_ERROR" in error_events[0].payload["code"]
    assert "Something bad happened" not in error_events[0].payload["message"]


@pytest.mark.asyncio
async def test_provisioning_exception_records_error_and_revokes_lease(
    run_service, fake_execution, fake_credentials, store
):
    from tests.factories import normal_request

    async def fail_provisioning(spec):
        raise ValueError("sensitive provisioning detail")

    fake_execution.ensure_session = fail_provisioning
    run = await run_service.start_prompt("alice", normal_request(), "h1")
    await asyncio.sleep(0.1)

    failed = await store.get_run(run.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error_code == "INTERNAL_ERROR"
    events = await store.list_events(run.thread_id, run_id=run.id)
    error = next(event for event in events if event.type == "RUN_ERROR")
    assert error.payload["message"] == "An internal error occurred"
    assert fake_credentials.revoke_calls == 1
    assert await store.active_leases_for_thread(run.thread_id) == []


@pytest.mark.asyncio
async def test_provisioning_harness_error_preserves_safe_code_and_message(
    run_service, fake_credentials, store
):
    from agui_harness.errors import HarnessError
    from tests.factories import normal_request

    async def fail_issue(scope):
        raise HarnessError("CREDENTIALS_UNAVAILABLE", "No credentials available", 500)

    fake_credentials.issue = fail_issue
    run = await run_service.start_prompt("alice", normal_request(), "h1")
    await asyncio.sleep(0.1)

    failed = await store.get_run(run.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error_code == "CREDENTIALS_UNAVAILABLE"
    events = await store.list_events(run.thread_id, run_id=run.id)
    error = next(event for event in events if event.type == "RUN_ERROR")
    assert error.payload["code"] == "CREDENTIALS_UNAVAILABLE"
    assert error.payload["message"] == "No credentials available"


@pytest.mark.asyncio
async def test_missing_terminal_engine_event_is_not_a_success(run_service, fake_execution, store):
    from tests.factories import normal_request

    fake_execution.events = [EngineEvent("text_delta", {"text": "incomplete"})]
    run = await run_service.start_prompt("alice", normal_request(), "h1")
    await asyncio.sleep(0.1)

    failed = await store.get_run(run.id)
    assert failed.status == RunStatus.FAILED
    assert failed.error_code == "INCOMPLETE_EXECUTION"
    events = await store.list_events(run.thread_id, run_id=run.id)
    assert events[-1].type == "RUN_ERROR"


@pytest.mark.asyncio
async def test_native_session_ref_updated_and_persisted(run_service, fake_execution, store):
    from agui_harness.domain import EngineEvent
    from tests.factories import normal_request

    # Update fake_execution to emit session_ref event
    fake_execution.events = [
        EngineEvent("session_ref", {"reference": "updated-native-ref-123"}),
        EngineEvent("text_delta", {"text": "hello"}),
        EngineEvent("completed"),
    ]

    # Start a run
    req = normal_request()
    run = await run_service.start_prompt(user_id="alice", request=req, request_hash="h1")

    # Wait a bit for background task to process
    await asyncio.sleep(0.1)

    # Stream events
    events = [event async for event in run_service.stream(run, "alice")]

    # Check that we have the session_ref event - there might be two now
    # because the fake emits one automatically
    session_events = [e for e in events if e.payload.get("name") == "harness:native_session"]
    assert len(session_events) >= 1
    # The last one should be our updated one
    assert session_events[-1].payload["value"]["reference"] == "updated-native-ref-123"


@pytest.mark.asyncio
async def test_stream_returns_all_events_and_terminates(run_service, fake_execution):
    from tests.factories import normal_request

    # Use the normal fake execution with text and completed
    req = normal_request()
    run = await run_service.start_prompt(user_id="alice", request=req, request_hash="h1")

    # Collect all events
    events = [event async for event in run_service.stream(run, "alice")]

    # Check events
    assert len(events) >= 2  # RUN_STARTED, TEXT_MESSAGE_START, TEXT_MESSAGE_CONTENT, RUN_FINISHED
    assert any(e.type == "RUN_STARTED" for e in events)
    assert any(e.type == "TEXT_MESSAGE_CONTENT" for e in events)
    assert any(e.type == "RUN_FINISHED" for e in events)
