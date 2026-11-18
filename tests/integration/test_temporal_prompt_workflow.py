import asyncio
import pytest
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


@pytest.mark.asyncio
async def test_prompt_workflow_executes_activity():
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services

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
    from agui_harness.temporal.services import configure_services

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
