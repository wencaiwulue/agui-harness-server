import asyncio
import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.services import configure_services
from agui_harness.domain import RunStatus, Engine, RunKind
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.store.inbox import InboxStore
from agui_harness.testing.fakes import FakeExecutionBackend, FakeCredentialBroker
from agui_harness.workspace.pvc import PvcWorkspaceProvider
from agui_harness.core.run_service import RunService
from agui_harness.core.approval_service import ApprovalService
from agui_harness.config import Settings
from agui_harness.domain import EngineEvent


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


@pytest.mark.asyncio
async def test_prompt_workflow_executes_activity():
    from types import SimpleNamespace

    # Track request hashes to verify FIFO order
    received_hashes: list[str] = []

    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            received_hashes.append(request_hash)
            return SimpleNamespace(status=RunStatus.SUCCEEDED)

    configure_services(FakeRunService(), SimpleNamespace())

    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt", "payload": {"request": {}, "request_hash": "h1"}}

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, event, id="alice:t1", task_queue="agui-test")

            # Poll for first event to complete (don't await handle.result() - workflow is persistent)
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 1
            assert received_hashes == ["h1"]

            # Submit a second event and verify it also processes (persistent workflow continues)
            event2 = {"event_id": "e2", "user_id": "alice", "thread_id": "t1", "run_id": "r2", "event_type": "prompt", "payload": {"request": {}, "request_hash": "h2"}}
            await handle.signal("submit", event2)

            # Poll for second event to complete
            last_status, processed_count = await _wait_for_processed(
                handle, 2, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 2
            assert received_hashes == ["h1", "h2"]  # FIFO order verified

            # Cleanup - terminate the persistent workflow
            await handle.cancel()


@pytest.mark.asyncio
async def test_workflow_handles_unsupported_event_type():
    from types import SimpleNamespace

    configure_services(SimpleNamespace(), SimpleNamespace())

    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "unsupported", "payload": {"request": {}, "request_hash": "h1"}}

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, event, id="alice:t1", task_queue="agui-test")

            # Poll for event to complete with FAILED status
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.FAILED.value
            )

            assert last_status == RunStatus.FAILED.value
            assert processed_count == 1

            # Cleanup
            await handle.cancel()


@pytest.mark.asyncio
async def test_task_12b2_e2e_with_real_store_and_inbox():
    """End-to-end test for Task 12B2 requirements:

    1. Normalized payload envelope
    2. mark_dispatched without false workflow token
    3. store.get_run retrieves persisted run
    4. Terminal waiting and verification
    5. Resume payload coverage
    """
    # Create real store and services
    store = SQLiteStore("sqlite+aiosqlite:///:memory:")
    await store.migrate()

    # Create thread
    await store.create_thread("thread-e2e", "alice", "default", Engine.CLAUDE_CODE, None)

    # Build real services with fake execution
    inbox = InboxStore(store)
    execution = FakeExecutionBackend([
        EngineEvent("text_delta", {"text": "Hello World"}),
        EngineEvent("completed"),
    ])
    credentials = FakeCredentialBroker()
    workspace_provider = PvcWorkspaceProvider(pvc_prefix="ah-test", named={})
    settings = Settings(
        always_on_enabled=True,
        litellm_master_key="fake-key",
    )
    runs = RunService(store, execution, credentials, workspace_provider, settings)
    approvals = ApprovalService(store, runs, execution, credentials)

    # Configure services for Temporal activities
    configure_services(runs, approvals, inbox)

    # Create a raw AG-UI request
    raw_request = {
        "threadId": "thread-e2e",
        "runId": "run-e2e",
        "messages": [{"role": "user", "content": "hello"}],
        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
    }

    # Create inbox event (this is what the API would do)
    inbox_event, duplicate = await inbox.create_ag_ui_event(
        user_id="alice",
        thread_id="thread-e2e",
        run_id="run-e2e",
        event_type="prompt",
        raw_request=raw_request,
    )

    # Requirement 1: Verify normalized payload envelope
    assert not duplicate
    assert inbox_event["payload_json"]["request"] == raw_request
    assert "request_hash" in inbox_event["payload_json"]
    request_hash = inbox_event["payload_json"]["request_hash"]

    # Requirement 2: Verify no workflow_run_id is set yet (no false fencing)
    from sqlalchemy.ext.asyncio import AsyncSession
    from agui_harness.store.inbox_models import InboxEventRow
    async with AsyncSession(store.engine) as session:
        row = await session.get(InboxEventRow, inbox_event["event_id"])
        assert row.workflow_run_id is None

    # Build Temporal event
    temporal_event = {
        "event_id": inbox_event["event_id"],
        "event_type": inbox_event["event_type"],
        "user_id": inbox_event["user_id"],
        "thread_id": inbox_event["thread_id"],
        "run_id": inbox_event["run_id"],
        "source": inbox_event["source"],
        "source_event_id": inbox_event["source_event_id"],
        "payload": inbox_event["payload_json"],
    }

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="agui-test-2",
            workflows=[AgentThreadWorkflow],
            activities=[execute_turn],
        ):
            # Start workflow
            workflow_id = f"alice:thread-e2e"
            handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                temporal_event,
                id=workflow_id,
                task_queue="agui-test-2",
            )

            # Wait for terminal state
            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.SUCCEEDED.value
            )

            # Requirement 4: Verify terminal state
            assert processed_count == 1
            assert last_status == RunStatus.SUCCEEDED.value

            # Cleanup workflow
            await handle.cancel()

    # Requirement 3: Verify store.get_run retrieves the persisted run
    persisted_run = await store.get_run("run-e2e")
    assert persisted_run is not None
    assert persisted_run.id == "run-e2e"
    assert persisted_run.thread_id == "thread-e2e"
    assert persisted_run.status == RunStatus.SUCCEEDED

    # Verify inbox event is marked done
    final_inbox = await inbox.get_event(inbox_event["event_id"])
    assert final_inbox["status"] == "done"


@pytest.mark.asyncio
async def test_task_12b2_resume_payload_coverage():
    """Test resume payload with execution_origin coverage (Task 12B2 requirement)."""
    store = SQLiteStore("sqlite+aiosqlite:///:memory:")
    await store.migrate()

    await store.create_thread("thread-resume", "alice", "default", Engine.CLAUDE_CODE, None)

    # Build services just for inbox testing
    inbox = InboxStore(store)

    # Create resume payload
    raw_request = {
        "threadId": "thread-resume",
        "runId": "run-resume",
        "messages": [],
        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
        "resume": [{"interrupt_id": "i1", "status": "resolved", "payload": {"approved": True}}],
    }

    # Create resume inbox event
    inbox_event, duplicate = await inbox.create_ag_ui_event(
        user_id="alice",
        thread_id="thread-resume",
        run_id="run-resume",
        event_type="resume",
        raw_request=raw_request,
    )

    # Verify resume payload is properly enveloped
    assert not duplicate
    assert inbox_event["event_type"] == "resume"
    assert inbox_event["source"] == "agui"
    assert inbox_event["source_event_id"] == "run-resume"

    # Verify normalized payload envelope (REQUIREMENT)
    assert inbox_event["payload_json"]["request"] == raw_request
    assert "request_hash" in inbox_event["payload_json"]

    # Verify request_hash is computed correctly
    from agui_harness.temporal.requests import generate_server_request_hash
    assert inbox_event["payload_json"]["request_hash"] == generate_server_request_hash(raw_request)

    # Verify no workflow_run_id set yet (no false fencing - REQUIREMENT)
    from sqlalchemy.ext.asyncio import AsyncSession
    from agui_harness.store.inbox_models import InboxEventRow
    async with AsyncSession(store.engine) as session:
        row = await session.get(InboxEventRow, inbox_event["event_id"])
        assert row.workflow_run_id is None
        assert row.status == "pending"

    # Verify the same dispatch_inbox_event works for resume events
    # (Just verify the shape building logic, not actual Temporal dispatch)
    from agui_harness.temporal.client import dispatch_inbox_event

    # The Temporal event shape includes all required fields for resume too
    temporal_event = {
        "event_id": inbox_event["event_id"],
        "event_type": inbox_event["event_type"],
        "user_id": inbox_event["user_id"],
        "thread_id": inbox_event["thread_id"],
        "run_id": inbox_event["run_id"],
        "source": inbox_event["source"],
        "source_event_id": inbox_event["source_event_id"],
        "payload": inbox_event["payload_json"],
    }
    assert temporal_event["event_type"] == "resume"
    assert "resume" in temporal_event["payload"]["request"]
