import asyncio

import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agui_harness.domain import RunStatus
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.workflows import AgentThreadWorkflow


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
async def test_workflow_waits_for_resume_and_repeated_interrupts():
    from types import SimpleNamespace

    from agui_harness.temporal.services import configure_services

    # Track the sequence of service calls
    service_calls: list[tuple[str, str]] = []
    received_hashes: list[str] = []

    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            service_calls.append(("start_prompt", user_id))
            received_hashes.append(request_hash)
            return SimpleNamespace(status=RunStatus.INTERRUPTED)

    class FakeApprovals:
        def __init__(self):
            self.resume_count = 0

        async def start_resume(self, user_id, request, request_hash):
            self.resume_count += 1
            service_calls.append(("start_resume", user_id))
            received_hashes.append(request_hash)
            # First resume returns INTERRUPTED, second returns SUCCEEDED
            if self.resume_count == 1:
                return SimpleNamespace(status=RunStatus.INTERRUPTED)
            else:
                return SimpleNamespace(status=RunStatus.SUCCEEDED)

    configure_services(FakeRunService(), FakeApprovals())

    # Define events
    prompt_event = {
        "event_id": "e1",
        "user_id": "alice",
        "thread_id": "t1",
        "run_id": "r1",
        "event_type": "prompt",
        "payload": {"request": "hello", "request_hash": "h1"}
    }
    first_resume = {
        "event_id": "e2",
        "user_id": "alice",
        "thread_id": "t1",
        "run_id": "r2",
        "event_type": "resume",
        "payload": {"request": "allow", "request_hash": "h2"}
    }
    second_resume = {
        "event_id": "e3",
        "user_id": "alice",
        "thread_id": "t1",
        "run_id": "r3",
        "event_type": "resume",
        "payload": {"request": "allow again", "request_hash": "h3"}
    }

    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            # 1. Start with prompt -> INTERRUPTED, wait for count == 1
            handle = await env.client.start_workflow(
                AgentThreadWorkflow.run,
                prompt_event,
                id="alice:t1",
                task_queue="agui-test"
            )

            last_status, processed_count = await _wait_for_processed(
                handle, 1, RunStatus.INTERRUPTED.value
            )

            assert last_status == RunStatus.INTERRUPTED.value
            assert processed_count == 1

            # 2. Signal first resume -> INTERRUPTED, wait for count == 2
            await handle.signal("submit", first_resume)

            last_status, processed_count = await _wait_for_processed(
                handle, 2, RunStatus.INTERRUPTED.value
            )

            assert last_status == RunStatus.INTERRUPTED.value
            assert processed_count == 2

            # 3. Signal second resume -> SUCCEEDED, wait for count == 3
            await handle.signal("submit", second_resume)

            last_status, processed_count = await _wait_for_processed(
                handle, 3, RunStatus.SUCCEEDED.value
            )

            assert last_status == RunStatus.SUCCEEDED.value
            assert processed_count == 3

            # 4. Assert exact ordered service calls and workflow remains persistent
            assert service_calls == [
                ("start_prompt", "alice"),
                ("start_resume", "alice"),
                ("start_resume", "alice")
            ]
            assert received_hashes == ["h1", "h2", "h3"]

            # Verify workflow is still running (persistent) by checking we can query it
            # and processed count remains at 3
            final_count = await handle.query("processed_event_count")
            assert final_count == 3

            # Cleanup - cancel the persistent workflow
            await handle.cancel()
