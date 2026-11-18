import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.activities import execute_turn
from agui_harness.domain import RunStatus


@pytest.mark.asyncio
async def test_prompt_workflow_executes_activity():
    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt", "payload": {"request": {}, "request_hash": "h1"}}
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services
    class FakeRunService:
        async def start_prompt(self, user_id, request, request_hash):
            return SimpleNamespace(status=RunStatus.SUCCEEDED)
    configure_services(FakeRunService(), SimpleNamespace())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, event, id="alice:t1", task_queue="agui-test")

            # Poll for first event to complete (don't await handle.result() - workflow is persistent)
            last_status = None
            for _ in range(30):
                last_status = await handle.query("last_status")
                processed_count = await handle.query("processed_event_count")
                if last_status == RunStatus.SUCCEEDED.value and processed_count == 1:
                    break
                import asyncio
                await asyncio.sleep(0.1)

            assert last_status == RunStatus.SUCCEEDED.value
            assert await handle.query("processed_event_count") == 1

            # Submit a second event and verify it also processes (persistent workflow continues)
            event2 = {"event_id": "e2", "user_id": "alice", "thread_id": "t1", "run_id": "r2", "event_type": "prompt", "payload": {"request": {}, "request_hash": "h2"}}
            await handle.signal("submit", event2)

            # Poll for second event to complete
            last_status = None
            for _ in range(30):
                last_status = await handle.query("last_status")
                processed_count = await handle.query("processed_event_count")
                if last_status == RunStatus.SUCCEEDED.value and processed_count == 2:
                    break
                import asyncio
                await asyncio.sleep(0.1)

            assert last_status == RunStatus.SUCCEEDED.value
            assert await handle.query("processed_event_count") == 2

            # Cleanup - terminate the persistent workflow
            await handle.cancel()


@pytest.mark.asyncio
async def test_workflow_handles_unsupported_event_type():
    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "unsupported", "payload": {"request": {}, "request_hash": "h1"}}
    from types import SimpleNamespace
    from agui_harness.temporal.services import configure_services
    configure_services(SimpleNamespace(), SimpleNamespace())
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="agui-test", workflows=[AgentThreadWorkflow], activities=[execute_turn]):
            handle = await env.client.start_workflow(AgentThreadWorkflow.run, event, id="alice:t1", task_queue="agui-test")

            # Poll for event to complete with FAILED status
            last_status = None
            for _ in range(30):
                last_status = await handle.query("last_status")
                processed_count = await handle.query("processed_event_count")
                if last_status == RunStatus.FAILED.value and processed_count == 1:
                    break
                import asyncio
                await asyncio.sleep(0.1)

            assert last_status == RunStatus.FAILED.value
            assert await handle.query("processed_event_count") == 1

            # Cleanup
            await handle.cancel()
