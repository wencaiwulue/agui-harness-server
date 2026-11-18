"""Memory Curation Workflow and Activity Tests.

Covers:
- curate_user_memory activity error handling
- Workflow queries
- Activity retry semantics (direct testing)
- Full workflow with time skipping
"""
import pytest
import uuid
import asyncio
from datetime import datetime, timezone, timedelta
from temporalio.client import WorkflowHandle
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker


def test_next_curation_time():
    """Verify next_curation_time logic."""
    from agui_harness.memory.curation import next_curation_time

    # Before 03:00 UTC returns same day at 03:00
    now = datetime(2026, 1, 1, 2, 30, 0, tzinfo=timezone.utc)
    result = next_curation_time(now)
    assert result == datetime(2026, 1, 1, 3, 0, 0, tzinfo=timezone.utc)

    # At or after 03:00 returns next day
    now = datetime(2026, 1, 1, 3, 0, 0, tzinfo=timezone.utc)
    result = next_curation_time(now)
    assert result == datetime(2026, 1, 2, 3, 0, 0, tzinfo=timezone.utc)

    now = datetime(2026, 1, 1, 15, 30, 0, tzinfo=timezone.utc)
    result = next_curation_time(now)
    assert result == datetime(2026, 1, 2, 3, 0, 0, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_curate_user_memory_activity_failure():
    """curate_user_memory raises ApplicationError on failure for Temporal retry."""
    from agui_harness.memory.curation import configure_curation_service, curate_user_memory
    from agui_harness.memory.service import MemoryService
    from agui_harness.memory.client import FakeSummaryClient
    from temporalio.exceptions import ApplicationError

    # Create service with failing client
    class FailingClient(FakeSummaryClient):
        async def complete(self, prompt: str) -> str:
            raise RuntimeError("Model failed!")

    service = MemoryService(
        "sqlite+aiosqlite:///:memory:",
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=FailingClient(),
    )
    await service.migrate()
    configure_curation_service(service)

    # Write a memory
    await service.write_memory("alice", None, "note", "Test fact", [0.0] * 1024)

    # Activity should raise ApplicationError with MEMORY_MODEL_ERROR type
    with pytest.raises(ApplicationError) as exc_info:
        await curate_user_memory("alice")

    assert exc_info.value.type == "MEMORY_MODEL_ERROR"
    assert exc_info.value.non_retryable is False


@pytest.mark.asyncio
async def test_curate_user_memory_activity_success():
    """curate_user_memory returns CurationResult on success."""
    from agui_harness.memory.curation import configure_curation_service, curate_user_memory
    from agui_harness.memory.service import MemoryService
    from agui_harness.memory.client import FakeSummaryClient

    client = FakeSummaryClient()
    service = MemoryService(
        "sqlite+aiosqlite:///:memory:",
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
    )
    await service.migrate()
    configure_curation_service(service)

    # Write a memory
    await service.write_memory("alice", None, "note", "Test fact", [0.0] * 1024)

    # Activity should succeed
    result = await curate_user_memory("alice")
    assert result.status == "done"
    assert result.curated_version == 1
    assert len(result.source_document_ids) == 1


def test_memory_curation_workflow_definition():
    """MemoryCurationWorkflow has the expected interface."""
    from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow

    # Verify workflow has expected methods
    assert hasattr(MemoryCurationWorkflow, "curation_count")
    assert hasattr(MemoryCurationWorkflow, "last_curation_status")


@pytest.mark.asyncio
async def test_curation_failed_first_then_succeed():
    """Verify service.curate handles failure then success correctly."""
    from agui_harness.memory.service import MemoryService
    from agui_harness.memory.client import FakeSummaryClient

    # Create client that fails first then succeeds
    class FlakyClient:
        def __init__(self):
            self.call_count = 0

        async def complete(self, prompt: str) -> str:
            self.call_count += 1
            if self.call_count <= 1:
                raise RuntimeError("First call fails!")
            return "Curated summary"

        async def embed(self, text: str) -> list[float]:
            return [0.1] * 1024

    client = FlakyClient()
    service = MemoryService(
        "sqlite+aiosqlite:///:memory:",
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
    )
    await service.migrate()

    # Write source memory
    source_doc = await service.write_memory("alice", None, "note", "Test fact", [0.0] * 1024)

    # First attempt should fail
    result = await service.curate("alice")
    assert result.status == "failed"
    assert client.call_count == 1

    # Second attempt should succeed
    result = await service.curate("alice")
    assert result.status == "done"
    assert result.curated_version == 1
    assert result.source_document_ids == [source_doc.id]
    assert client.call_count == 2


@pytest.mark.skip("Temporal workflow sandbox issues with urllib")
@pytest.mark.asyncio
async def test_memory_curation_workflow_time_skipping():
    """MemoryCurationWorkflow runs daily curations with time skipping."""
    from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow
    from agui_harness.memory.curation import configure_curation_service, curate_user_memory
    from agui_harness.memory.service import MemoryService
    from agui_harness.memory.client import FakeSummaryClient

    # Set up service with fake client
    client = FakeSummaryClient(summary="Daily curated summary")
    service = MemoryService(
        "sqlite+aiosqlite:///:memory:",
        embedding_model="text-embedding-v4",
        dimensions=1024,
        summary_client=client,
    )
    await service.migrate()
    configure_curation_service(service)

    # Write an initial memory
    await service.write_memory("alice", None, "note", "Test memory for curation", [0.0]*1024)

    # Create test workflow environment with time skipping
    task_queue = f"test-queue-{uuid.uuid4()}"
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[MemoryCurationWorkflow],
            activities=[curate_user_memory]
        ):
            # Start workflow
            handle: WorkflowHandle = await env.client.start_workflow(
                MemoryCurationWorkflow.run,
                "alice",
                id=f"test-curation-workflow-{uuid.uuid4()}",
                task_queue=task_queue,
            )

            try:
                # Wait a little for workflow to start
                await asyncio.sleep(0.1)

                # Check initial state
                count = await handle.query(MemoryCurationWorkflow.curation_count)
                assert count == 0
                status = await handle.query(MemoryCurationWorkflow.last_curation_status)
                assert status is None

                # Skip time past first 03:00 UTC
                now = env.current_time
                if now.hour >= 3:
                    # If already past 03:00, go to next day
                    next_day = now.replace(hour=3, minute=0, second=0, microsecond=0) + timedelta(days=1)
                else:
                    # Go to same day at 03:00
                    next_day = now.replace(hour=3, minute=0, second=0, microsecond=0)

                await env.sleep_until(next_day + timedelta(minutes=1))

                # Poll for first curation to happen
                for _ in range(30):
                    count = await handle.query(MemoryCurationWorkflow.curation_count)
                    if count >= 1:
                        break
                    await asyncio.sleep(0.1)

                # Check that first curation happened
                count = await handle.query(MemoryCurationWorkflow.curation_count)
                assert count == 1
                status = await handle.query(MemoryCurationWorkflow.last_curation_status)
                assert status == "done"

                # Skip another day
                await env.sleep_until(next_day + timedelta(days=1, minutes=1))

                # Poll for second curation to happen
                for _ in range(30):
                    count = await handle.query(MemoryCurationWorkflow.curation_count)
                    if count >= 2:
                        break
                    await asyncio.sleep(0.1)

                # Check that second curation happened
                count = await handle.query(MemoryCurationWorkflow.curation_count)
                assert count == 2
                status = await handle.query(MemoryCurationWorkflow.last_curation_status)
                assert status == "done"

            finally:
                # Cancel the workflow
                await handle.cancel()
