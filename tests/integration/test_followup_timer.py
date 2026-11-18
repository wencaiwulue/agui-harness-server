import asyncio
import hashlib
import pytest
from datetime import datetime, timedelta, timezone
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.activities import execute_turn
from agui_harness.domain import RunStatus


async def _wait_for_processed(handle, expected_count, expected_status=None):
    """Helper to poll for workflow state with bounded retries."""
    last_status = None
    processed_count = 0
    for _ in range(30):
        last_status = await handle.query("last_status")
        processed_count = await handle.query("processed_event_count")
        if processed_count == expected_count:
            if expected_status is None or last_status == expected_status:
                break
        await asyncio.sleep(0.1)
    return last_status, processed_count


def test_next_followup_time_validation():
    """Test validation of next_followup_time function."""
    from agui_harness.temporal.workflows import next_followup_time

    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Valid case: UTC, future
    result = next_followup_time("2026-01-01T13:00:00Z", now)
    assert result.isoformat() == "2026-01-01T13:00:00+00:00"
    assert result.tzinfo == timezone.utc

    # Valid case: RFC3339 with +00:00
    result = next_followup_time("2026-01-01T13:00:00+00:00", now)
    assert result.isoformat() == "2026-01-01T13:00:00+00:00"

    # Error: naive datetime (no timezone in run_at)
    with pytest.raises(ValueError, match="run_at must include timezone"):
        next_followup_time("2026-01-01T13:00:00", now)

    # Error: non-UTC timezone
    with pytest.raises(ValueError, match="run_at must be in UTC"):
        next_followup_time("2026-01-01T13:00:00+01:00", now)

    # Error: past time
    with pytest.raises(ValueError, match="run_at must be in the future"):
        next_followup_time("2026-01-01T11:00:00Z", now)

    # Error: exactly now (not future)
    with pytest.raises(ValueError, match="run_at must be in the future"):
        next_followup_time("2026-01-01T12:00:00Z", now)

    # Error: naive now parameter
    now_naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(ValueError, match="now must include timezone"):
        next_followup_time("2026-01-01T13:00:00Z", now_naive)


@pytest.mark.asyncio
async def test_followup_timer_does_not_block_later_events():
    """Test that a scheduled follow-up doesn't block later ordinary events."""
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services

    # Track the sequence of processed events
    processed_events: list[str] = []

    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            processed_events.append(request_hash)
            return SimpleNamespace(status=RunStatus.SUCCEEDED)

    configure_services(FakeRunService(), SimpleNamespace())

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            # 1. Submit a follow-up event scheduled for 1 hour in the future
            future_time = datetime.now(timezone.utc) + timedelta(hours=1)
            followup_event = {
                "event_id": "e1",
                "user_id": "alice",
                "thread_id": "t1",
                "run_id": "r1",
                "event_type": "followup",
                "run_at": future_time.isoformat().replace("+00:00", "Z"),
                "payload": {"request": "follow up later", "request_hash": "followup-hash"}
            }

            handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                followup_event,
                id="alice:t1",
                task_queue="agui-test"
            )

            # 2. Immediately submit a regular prompt event - it should process first
            prompt_event = {
                "event_id": "e2",
                "user_id": "alice",
                "thread_id": "t1",
                "run_id": "r2",
                "event_type": "prompt",
                "payload": {"request": "process now", "request_hash": "prompt-hash"}
            }
            await handle.signal("submit", prompt_event)

            # 3. Wait for the prompt to process - this demonstrates the follow-up didn't block it
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 1
            assert processed_events == ["prompt-hash"]  # Prompt processed first

            # Cleanup
            await handle.cancel()


@pytest.mark.asyncio
async def test_followup_timer_with_time_advance():
    """Test real Temporal time-skipping: followup doesn't execute before run_at, executes after time advance."""
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services

    # Track the sequence of processed events
    processed_events: list[str] = []

    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            processed_events.append(request_hash)
            return SimpleNamespace(status=RunStatus.SUCCEEDED)

    configure_services(FakeRunService(), SimpleNamespace())

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            # 1. Start workflow with no initial event
            handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                None,
                id="alice:t1",
                task_queue="agui-test"
            )

            # 2. Submit a follow-up event scheduled for 1 hour in the future
            future_time = datetime.now(timezone.utc) + timedelta(hours=1)
            followup_event = {
                "event_id": "e1",
                "user_id": "alice",
                "thread_id": "t1",
                "run_id": "r1",
                "event_type": "followup",
                "run_at": future_time.isoformat().replace("+00:00", "Z"),
                "payload": {"request": "follow up later", "request_hash": "followup-hash"}
            }
            await handle.signal("submit", followup_event)

            # 3. Immediately submit an ordinary prompt event
            prompt_event = {
                "event_id": "e2",
                "user_id": "alice",
                "thread_id": "t1",
                "run_id": "r2",
                "event_type": "prompt",
                "payload": {"request": "process now", "request_hash": "prompt-hash"}
            }
            await handle.signal("submit", prompt_event)

            # 4. Wait for the prompt to process (follow-up should still be waiting)
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 1
            assert processed_events == ["prompt-hash"]

            # 5. Verify follow-up hasn't executed yet (count is still 1)
            final_count = await handle.query("processed_event_count")
            assert final_count == 1

            # 6. Advance time past the follow-up deadline
            await env.sleep(timedelta(hours=2))

            # 7. Wait for follow-up to process
            last_status, processed_count = await _wait_for_processed(
                handle, 2, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 2
            assert processed_events == ["prompt-hash", "followup-hash"]

            # Cleanup
            await handle.cancel()


@pytest.mark.asyncio
async def test_followup_due_event_processing():
    """Test that followup_due events get processed correctly."""
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services

    # Track the sequence of processed events
    processed_events: list[str] = []

    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            processed_events.append(request_hash)
            return SimpleNamespace(status=RunStatus.SUCCEEDED)

    configure_services(FakeRunService(), SimpleNamespace())

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            # Start workflow with a followup_due event directly
            event = {
                "event_id": "e1",
                "user_id": "alice",
                "thread_id": "t1",
                "run_id": "r1",
                "event_type": "followup_due",
                "source": "followup",
                "payload": {"request": "process now", "request_hash": "followup-hash"}
            }

            handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                event,
                id="alice:t1",
                task_queue="agui-test"
            )

            # Wait for the event to be processed
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 1
            assert processed_events == ["followup-hash"]

            # Cleanup
            await handle.cancel()


def test_api_create_followup():
    """Test the API endpoint for creating follow-ups."""
    from unittest.mock import MagicMock, patch, AsyncMock
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store with a thread
    mock_store = MagicMock()
    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"
    mock_thread.engine = MagicMock()
    mock_thread.engine.value = "claude_code"
    mock_thread.workspace_id = "ws1"
    mock_thread.model = None
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    # Create mock services
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    # Create app
    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.temporal_client = MagicMock()

    # Mock the inbox
    mock_inbox = MagicMock()
    mock_event = {
        "event_id": "test-event-id",
        "event_type": "followup",
        "user_id": "alice",
        "thread_id": "t1",
        "run_id": "test-run-id",
        "source": "followup",
        "source_event_id": "test-event-id",
        "request_hash": "testhash",
        "payload_json": {"request": "follow up later", "request_hash": "testhash", "run_at": "2026-01-01T12:00:00Z"},
        "status": "pending",
        "available_at": None,
        "created_at": "2026-01-01T12:00:00Z"
    }
    mock_inbox.create_followup_event = AsyncMock(return_value=(mock_event, False))
    mock_inbox.mark_dispatched = AsyncMock()
    app.state.inbox = mock_inbox

    client = TestClient(app)

    # Mock dispatch_inbox_event
    with patch("agui_harness.api.followups.dispatch_inbox_event", new_callable=AsyncMock) as mock_dispatch_inbox_event:
        future_time = datetime.now(timezone.utc) + timedelta(hours=1)

        # Valid request
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={
                "run_at": future_time.isoformat().replace("+00:00", "Z"),
                "prompt": "follow up later"
            }
        )

        assert response.status_code == 202
        data = response.json()
        assert "accepted" in data
        assert data["accepted"] is True
        assert "event_id" in data
        mock_dispatch_inbox_event.assert_called_once()


def test_api_followup_validation():
    """Test API validation for follow-up creation."""
    from unittest.mock import MagicMock, patch, AsyncMock
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store with a thread
    mock_store = MagicMock()
    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"
    mock_thread.engine = MagicMock()
    mock_thread.engine.value = "claude_code"
    mock_thread.workspace_id = "ws1"
    mock_thread.model = None
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    # Create mock services - make sure settings is present
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    # Create app
    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.temporal_client = MagicMock()

    # Mock the inbox
    mock_inbox = MagicMock()
    mock_event = {
        "event_id": "test-event-id",
        "event_type": "followup",
        "user_id": "alice",
        "thread_id": "t1",
        "run_id": "test-run-id",
        "source": "followup",
        "source_event_id": "test-event-id",
        "request_hash": "testhash",
        "payload_json": {"request": "test", "request_hash": "testhash", "run_at": "2026-01-01T12:00:00Z"},
        "status": "pending",
        "available_at": None,
        "created_at": "2026-01-01T12:00:00Z"
    }
    mock_inbox.create_followup_event = AsyncMock(return_value=(mock_event, False))
    app.state.inbox = mock_inbox

    client = TestClient(app)

    # Patch dispatch_inbox_event
    with patch("agui_harness.api.followups.dispatch_inbox_event", new_callable=AsyncMock):
        # Missing X-User-ID header
        response = client.post("/v1/threads/t1/followups", json={"run_at": "2026-01-01T00:00:00Z", "prompt": "test"})
        assert response.status_code == 401

        # Thread not found
        mock_store.get_thread = AsyncMock(return_value=None)
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"run_at": "2026-01-01T00:00:00Z", "prompt": "test"}
        )
        assert response.status_code == 404

        # Restore thread for next test
        mock_store.get_thread = AsyncMock(return_value=mock_thread)

        # Not your thread - should return 404 (not 403) to not leak existence
        mock_thread.user_id = "bob"
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"run_at": "2026-01-01T00:00:00Z", "prompt": "test"}
        )
        assert response.status_code == 404
        mock_thread.user_id = "alice"  # Restore

        # Missing run_at
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"prompt": "test"}
        )
        assert response.status_code == 400

        # Missing prompt
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"run_at": "2026-01-01T00:00:00Z"}
        )
        assert response.status_code == 400

        # Past run_at
        past_time = datetime.now(timezone.utc) - timedelta(hours=1)
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"run_at": past_time.isoformat().replace("+00:00", "Z"), "prompt": "test"}
        )
        assert response.status_code == 400

        # Non-UTC timezone
        response = client.post(
            "/v1/threads/t1/followups",
            headers={"X-User-ID": "alice"},
            json={"run_at": "2026-01-01T00:00:00+01:00", "prompt": "test"}
        )
        assert response.status_code == 400


def test_api_followups_disabled_by_default():
    """Test that followups API is not available when always_on is disabled."""
    from unittest.mock import MagicMock, AsyncMock
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store with a thread
    mock_store = MagicMock()
    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"
    mock_thread.engine = MagicMock()
    mock_thread.engine.value = "claude_code"
    mock_thread.workspace_id = "ws1"
    mock_thread.model = None
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    # Create mock services
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=False)
    mock_approvals = MagicMock()

    # Create app
    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Followups endpoint should not exist
    future_time = datetime.now(timezone.utc) + timedelta(hours=1)
    response = client.post(
        "/v1/threads/t1/followups",
        headers={"X-User-ID": "alice"},
        json={
            "run_at": future_time.isoformat().replace("+00:00", "Z"),
            "prompt": "follow up later"
        }
    )

    # Should be 404 or 405 since the route isn't registered
    assert response.status_code in (404, 405)
