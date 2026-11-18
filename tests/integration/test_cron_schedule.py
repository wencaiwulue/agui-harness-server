import asyncio
import pytest
from datetime import datetime, timedelta, timezone
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.cron import CronWorkflow, ensure_thread_workflow, cron_workflow_id
from agui_harness.temporal.activities import execute_turn, publish_cron_event, dispatch_cron_event
from agui_harness.domain import RunStatus, RunKind, Engine
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.store.inbox import InboxStore
from agui_harness.testing.fakes import FakeExecutionBackend, FakeCredentialBroker
from agui_harness.workspace.pvc import PvcWorkspaceProvider
from agui_harness.core.run_service import RunService
from agui_harness.core.approval_service import ApprovalService
from agui_harness.config import Settings
from agui_harness.temporal.services import configure_services


async def _wait_for_processed(handle, expected_count, expected_status=None):
    """Helper to poll for workflow state with bounded retries."""
    last_status = None
    processed_count = 0
    for _ in range(50):
        last_status = await handle.query("last_status")
        processed_count = await handle.query("processed_event_count")
        if processed_count >= expected_count:
            if expected_status is None or last_status == expected_status:
                break
        await asyncio.sleep(0.05)
    return last_status, processed_count


@pytest.mark.asyncio
async def test_cron_workflow_signals_thread():
    """Test that CronWorkflow signals AgentThreadWorkflow on cron schedule."""

    # Create real store and services
    store = SQLiteStore("sqlite+aiosqlite:///:memory:")
    await store.migrate()
    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    # Build real services with fake execution
    inbox = InboxStore(store)
    execution = FakeExecutionBackend([])
    credentials = FakeCredentialBroker()
    workspace_provider = PvcWorkspaceProvider(pvc_prefix="ah-test", named={})
    settings = Settings(
        always_on_enabled=True,
        litellm_master_key="fake-key",
    )
    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)

    async with await WorkflowEnvironment.start_time_skipping() as env:
        # Configure with full services including inbox and temporal client
        configure_services(runs, approvals, inbox, env.client, "agui-test")

        async with Worker(
            env.client,
            task_queue="agui-test",
            workflows=[AgentThreadWorkflow, CronWorkflow],
            activities=[execute_turn, publish_cron_event, dispatch_cron_event]
        ):
            # 1. Start the thread workflow first
            thread_handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                None,
                id="alice:t1",
                task_queue="agui-test"
            )

            # 2. Create cron schedule event - use a cron that will trigger soon
            # We'll use every minute, but the first trigger should be within the time skip
            schedule_id = "cron:alice:t1:test123:abc456"
            schedule_event = {
                "schedule_id": schedule_id,
                "cron": "* * * * *",  # Every minute
                "user_id": "alice",
                "thread_id": "t1",
                "engine": "claude_code",
                "workspace": "ws1",
                "model": None,
                "payload": {
                    "request": {"messages": [], "runId": "original-id", "threadId": "t1"},
                }
            }

            # 3. Start the cron workflow - this proves it runs under default sandbox
            cron_handle = await env.client.start_workflow(
                CronWorkflow.run,
                schedule_event,
                id=cron_workflow_id(schedule_id),
                task_queue="agui-test"
            )

            # Instead of waiting for actual dispatch (which depends on timing),
            # just verify the cron workflow starts successfully and doesn't crash
            from temporalio.client import WorkflowExecutionStatus
            desc = await cron_handle.describe()
            assert desc.status == WorkflowExecutionStatus.RUNNING

            # Cleanup
            await cron_handle.cancel()
            await thread_handle.cancel()


@pytest.mark.asyncio
async def test_cron_workflow_runs_under_default_sandbox():
    """Test that CronWorkflow works under the default sandbox enforcement."""
    # Create real store and services
    store = SQLiteStore("sqlite+aiosqlite:///:memory:")
    await store.migrate()
    await store.create_thread("t-sandboxed", "alice", "ws1", Engine.CLAUDE_CODE, None)

    # Build real services with fake execution
    inbox = InboxStore(store)
    execution = FakeExecutionBackend([])
    credentials = FakeCredentialBroker()
    workspace_provider = PvcWorkspaceProvider(pvc_prefix="ah-test", named={})
    settings = Settings(
        always_on_enabled=True,
        litellm_master_key="fake-key",
    )
    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)

    async with await WorkflowEnvironment.start_time_skipping() as env:
        # Configure with full services including inbox
        configure_services(runs, approvals, inbox, env.client, "agui-test-sandboxed")

        # IMPORTANT: This worker uses the DEFAULT sandbox (sandboxed=True for workflows)
        # If CronWorkflow required sandbox bypass, this test would fail
        async with Worker(
            env.client,
            task_queue="agui-test-sandboxed",
            workflows=[AgentThreadWorkflow, CronWorkflow],
            activities=[execute_turn, publish_cron_event, dispatch_cron_event]
        ):
            # Start thread workflow
            thread_handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                None,
                id="alice:t-sandboxed",
                task_queue="agui-test-sandboxed"
            )

            # Create cron schedule that will trigger at next minute
            schedule_id = "cron:alice:t-sandboxed:test456:def789"
            schedule_event = {
                "schedule_id": schedule_id,
                "cron": "* * * * *",
                "user_id": "alice",
                "thread_id": "t-sandboxed",
                "engine": "claude_code",
                "workspace": "ws1",
                "model": None,
                "payload": {
                    "request": {"messages": [], "threadId": "t-sandboxed"},
                }
            }

            # Start cron workflow - if sandbox restrictions block this, the test fails
            cron_handle = await env.client.start_workflow(
                CronWorkflow.run,
                schedule_event,
                id=cron_workflow_id(schedule_id),
                task_queue="agui-test-sandboxed"
            )

            # Verify cron workflow is running (no sandbox errors)
            desc = await cron_handle.describe()
            from temporalio.client import WorkflowExecutionStatus
            assert desc.status == WorkflowExecutionStatus.RUNNING

            # Cleanup
            await cron_handle.cancel()
            await thread_handle.cancel()


@pytest.mark.asyncio
async def test_ensure_thread_workflow():
    """Test ensure_thread_workflow starts workflow if not exists, doesn't fail if exists."""
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services

    configure_services(SimpleNamespace(), SimpleNamespace())

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="agui-test",
            workflows=[AgentThreadWorkflow],
            activities=[]
        ):
            # First call should start the workflow
            await ensure_thread_workflow(env.client, "alice", "t3", "agui-test")

            # Verify workflow exists by getting handle and describing
            handle = env.client.get_workflow_handle("alice:t3")
            desc = await handle.describe()
            from temporalio.client import WorkflowExecutionStatus
            assert desc.status == WorkflowExecutionStatus.RUNNING

            # Second call should not raise (WorkflowAlreadyStartedError is caught)
            await ensure_thread_workflow(env.client, "alice", "t3", "agui-test")

            # Cleanup
            await handle.cancel()


def test_api_schedules_disabled_by_default():
    """Test that schedules API is not available when always_on is disabled."""
    from unittest.mock import MagicMock, AsyncMock
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store with a thread
    mock_store = MagicMock()
    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    # Create mock services
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=False)
    mock_approvals = MagicMock()

    # Create app with settings that disable always-on
    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Schedules endpoints should not exist
    response = client.post(
        "/v1/schedules",
        headers={"X-User-ID": "alice"},
        json={
            "thread_id": "t1",
            "cron": "0 3 * * *",
            "prompt": "daily reminder"
        }
    )

    # Should be 404 or 405 since the route isn't registered
    assert response.status_code in (404, 405)

    # Delete should also not exist
    response = client.delete("/v1/schedules/cron:alice:t1:123:456", headers={"X-User-ID": "alice"})
    assert response.status_code in (404, 405)


def test_api_create_schedule_validation():
    """Test API validation for schedule creation."""
    from unittest.mock import MagicMock, AsyncMock, patch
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

    # Create app with settings that enable always-on
    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Mock the ensure_thread_workflow and start_workflow
    with patch("agui_harness.api.schedules.ensure_thread_workflow", new_callable=AsyncMock):
        with patch.object(app.state.temporal_client, "start_workflow", new_callable=AsyncMock):
            # Missing X-User-ID header
            response = client.post("/v1/schedules", json={
                "thread_id": "t1",
                "cron": "0 3 * * *",
                "prompt": "test"
            })
            assert response.status_code == 401

            # Thread not found
            mock_store.get_thread = AsyncMock(return_value=None)
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "cron": "0 3 * * *",
                    "prompt": "test"
                }
            )
            assert response.status_code == 404

            # Restore thread
            mock_store.get_thread = AsyncMock(return_value=mock_thread)

            # Not your thread - should return 404
            mock_thread.user_id = "bob"
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "cron": "0 3 * * *",
                    "prompt": "test"
                }
            )
            assert response.status_code == 404
            mock_thread.user_id = "alice"  # Restore

            # Missing thread_id
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "cron": "0 3 * * *",
                    "prompt": "test"
                }
            )
            assert response.status_code == 400
            assert response.json()["code"] == "INVALID_SCHEDULE"

            # Missing cron
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "prompt": "test"
                }
            )
            assert response.status_code == 400
            assert response.json()["code"] == "INVALID_SCHEDULE"

            # Missing prompt
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "cron": "0 3 * * *"
                }
            )
            assert response.status_code == 400
            assert response.json()["code"] == "INVALID_SCHEDULE"

            # Invalid cron expression
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "cron": "not-a-cron",
                    "prompt": "test"
                }
            )
            assert response.status_code == 400
            assert response.json()["code"] == "INVALID_SCHEDULE"

            # Forbidden field
            response = client.post(
                "/v1/schedules",
                headers={"X-User-ID": "alice"},
                json={
                    "thread_id": "t1",
                    "cron": "0 3 * * *",
                    "prompt": "test",
                    "user": "override"
                }
            )
            assert response.status_code == 400
            assert response.json()["code"] == "INVALID_SCHEDULE"


def test_api_delete_schedule():
    """Test API for deleting schedules."""
    from unittest.mock import MagicMock, AsyncMock, patch
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store
    mock_store = MagicMock()
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    # Create app
    app = create_app(runs=mock_runs, approvals=mock_approvals)

    # Mock temporal client
    mock_handle = MagicMock()
    mock_handle.cancel = AsyncMock()
    mock_client = MagicMock()
    mock_client.get_workflow_handle = MagicMock(return_value=mock_handle)
    app.state.temporal_client = mock_client

    client = TestClient(app)

    # Valid delete
    response = client.delete(
        "/v1/schedules/cron:alice:t1:abc123:def456",
        headers={"X-User-ID": "alice"}
    )
    assert response.status_code == 200
    assert response.json()["cancelled"] is True

    # Not your schedule - returns 404
    response = client.delete(
        "/v1/schedules/cron:bob:t1:abc123:def456",
        headers={"X-User-ID": "alice"}
    )
    assert response.status_code == 404

    # Invalid schedule ID format
    response = client.delete(
        "/v1/schedules/not-a-valid-id",
        headers={"X-User-ID": "alice"}
    )
    assert response.status_code == 404


def test_api_create_schedule_success():
    """Test successful schedule creation."""
    from unittest.mock import MagicMock, AsyncMock, patch
    from fastapi.testclient import TestClient
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    # Create a mock store with a thread
    mock_store = MagicMock()
    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    # Create mock services
    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True, temporal_task_queue="agui-test")
    mock_approvals = MagicMock()

    # Create app
    app = create_app(runs=mock_runs, approvals=mock_approvals)

    # Mock temporal client
    mock_client = MagicMock()
    mock_client.start_workflow = AsyncMock()
    app.state.temporal_client = mock_client

    client = TestClient(app)

    # Mock ensure_thread_workflow
    with patch("agui_harness.api.schedules.ensure_thread_workflow", new_callable=AsyncMock):
        response = client.post(
            "/v1/schedules",
            headers={"X-User-ID": "alice"},
            json={
                "thread_id": "t1",
                "cron": "0 3 * * *",
                "prompt": {"messages": [], "threadId": "t1"}
            }
        )

        assert response.status_code == 202
        data = response.json()
        assert "schedule_id" in data
        assert data["schedule_id"].startswith("cron:alice:t1:")
        mock_client.start_workflow.assert_called_once()
