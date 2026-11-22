"""Production Temporal worker and daily curation discovery (Task 12A).

This module provides:
- registered_workflows: Returns the three required workflow classes
- registered_activities: Returns the two required activity functions
- ensure_daily_curation: Idempotent workflow starter with deterministic IDs
- User ID discovery from both threads and memory_documents tables
- Background discovery loop with retries
- main: Worker entrypoint with full service wiring

Constraints:
- always_on_enabled must be True
- database_url must be PostgreSQL
- No secrets in logs or error messages
- Workflow IDs contain no colons
- Multi-replica safe via Temporal's WorkflowAlreadyStartedError
"""
import asyncio
import logging
from collections.abc import Sequence
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.worker import Worker

from agui_harness.config import Settings
from agui_harness.core.bootstrap import build_services
from agui_harness.memory.client import LiteLLMSummaryClient
from agui_harness.memory.curation import configure_curation_service, curate_user_memory
from agui_harness.memory.service import MemoryService
from agui_harness.store.inbox import InboxStore
from agui_harness.store.memory_models import MemoryDocumentRow
from agui_harness.store.models import ThreadRow
from agui_harness.temporal.activities import execute_turn
from agui_harness.temporal.cron import CronWorkflow
from agui_harness.temporal.curation_workflow import MemoryCurationWorkflow
from agui_harness.temporal.recovery import InboxRecoveryService
from agui_harness.temporal.services import configure_services
from agui_harness.temporal.workflows import AgentThreadWorkflow

# Logger with no sensitive information
logger = logging.getLogger(__name__)

# Default discovery interval (30 seconds)
DEFAULT_DISCOVERY_INTERVAL = 30


def registered_workflows() -> list[Any]:
    """Return the exact set of registered workflow classes.

    Returns exactly: AgentThreadWorkflow, CronWorkflow, MemoryCurationWorkflow
    """
    return [AgentThreadWorkflow, CronWorkflow, MemoryCurationWorkflow]


def registered_activities() -> list[Any]:
    """Return the exact set of registered activity functions.

    Returns exactly: execute_turn, curate_user_memory, publish_cron_event, dispatch_cron_event
    """
    from agui_harness.temporal.activities import dispatch_cron_event, publish_cron_event
    return [execute_turn, curate_user_memory, publish_cron_event, dispatch_cron_event]


def _memory_curation_workflow_id(user_id: str) -> str:
    """Generate deterministic workflow ID for memory curation.

    Format: memory-curation/{user_id} (no colons)

    Args:
        user_id: User to curate for

    Returns:
        Deterministic workflow ID with no colons

    Raises:
        ValueError: If user_id contains colons or is empty
    """
    if not user_id:
        raise ValueError("user_id must not be empty")
    if ":" in user_id:
        raise ValueError("user_id must not contain colons")
    return f"memory-curation/{user_id}"


async def ensure_daily_curation(
    client: Client,
    user_id: str,
    task_queue: str,
) -> None:
    """Ensure MemoryCurationWorkflow is running for a user (idempotent).

    Starts the workflow only if not already running. Safe for multiple
    worker replicas to call concurrently.

    Args:
        client: Temporal client
        user_id: User to ensure curation for
        task_queue: Task queue to use
    """
    workflow_id = _memory_curation_workflow_id(user_id)
    try:
        await client.start_workflow(
            MemoryCurationWorkflow.run,
            user_id,
            id=workflow_id,
            task_queue=task_queue,
        )
        logger.debug("Started memory curation workflow for user")
    except WorkflowAlreadyStartedError:
        # Already running - nothing to do
        logger.debug("Memory curation workflow already running for user")
    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        # Log safely without exposing sensitive details
        logger.warning("Failed to start memory curation workflow: %s", type(e).__name__)


async def _discover_user_ids(session: AsyncSession) -> Sequence[str]:
    """Discover distinct user IDs from threads and memory_documents.

    Args:
        session: Database session

    Returns:
        Sequence of distinct user IDs, empty on failure
    """
    user_ids: set[str] = set()

    try:
        # First query: user_ids from threads
        thread_result = await session.scalars(
            select(ThreadRow.user_id).distinct()
        )
        for user_id in thread_result.unique().all():
            if user_id:
                user_ids.add(user_id)
    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        logger.warning("Failed to query users from threads: %s", type(e).__name__)

    try:
        # Second query: user_ids from memory_documents
        memory_result = await session.scalars(
            select(MemoryDocumentRow.user_id).distinct()
        )
        for user_id in memory_result.unique().all():
            if user_id:
                user_ids.add(user_id)
    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        logger.warning("Failed to query users from memory_documents: %s", type(e).__name__)

    return list(user_ids)


async def _discovery_loop(
    engine: AsyncEngine,
    client: Client,
    task_queue: str,
    interval_seconds: int = DEFAULT_DISCOVERY_INTERVAL,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Background discovery loop that finds users and ensures curation workflows.

    Args:
        engine: Database engine for discovery queries
        client: Temporal client
        task_queue: Task queue for workflows
        interval_seconds: Polling interval
        stop_event: Event to signal loop termination
    """
    if stop_event is None:
        stop_event = asyncio.Event()

    logger.info("Starting user discovery loop")

    while not stop_event.is_set():
        try:
            # Create session for this discovery pass
            async with AsyncSession(engine) as session:
                # Discover users
                user_ids = await _discover_user_ids(session)

                if user_ids:
                    logger.debug("Discovered %d users", len(user_ids))

                    # Ensure curation workflow for each user
                    for user_id in user_ids:
                        try:
                            await ensure_daily_curation(client, user_id, task_queue)
                        except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                            # Log safely per user without exposing details
                            logger.debug(
                                "Failed to ensure curation for user: %s",
                                type(e).__name__
                            )
                else:
                    logger.debug("No users discovered in this pass")

        except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
            # Catch all to keep the loop running - log safely
            logger.warning("Discovery pass failed: %s", type(e).__name__)

        # Wait for interval or stop signal
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            # Timeout is expected - continue loop
            pass

    logger.info("Discovery loop stopped")


async def main(
    settings: Settings,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Run the production Temporal worker.

    Args:
        settings: Configuration settings
        stop_event: Optional event to trigger graceful shutdown

    Raises:
        ValueError: If always_on_enabled is False or database_url is not PostgreSQL
    """
    # Validate settings first with safe error messages
    if not settings.always_on_enabled:
        raise ValueError("always_on_enabled must be True")

    if not settings.database_url.startswith(("postgresql", "postgres")):
        raise ValueError("PostgreSQL database_url is required")

    logger.info("Starting Temporal worker")

    # Build core services
    runs, approvals, _ = build_services(settings)

    # Migrate the store
    await runs.store.migrate()

    # Create inbox store
    inbox = InboxStore(runs.store)

    # Create MemoryService with configured settings
    memory_service = MemoryService(
        url=settings.database_url,
        embedding_model=settings.embedding_model,
        dimensions=settings.embedding_dimensions,
        summary_client=LiteLLMSummaryClient(
            base_url=settings.litellm_base_url,
            api_key=settings.litellm_master_key,
            completion_model=settings.memory_model,
            embedding_model=settings.embedding_model,
        ),
        memory_model=settings.memory_model,
    )

    # Migrate memory tables
    await memory_service.migrate()

    # Connect to Temporal first so client is available for configure_services
    client = await Client.connect(
        settings.temporal_host,
        namespace=settings.temporal_namespace,
    )

    # Configure services for Temporal activities (including client for dispatch)
    configure_services(runs, approvals, inbox, client, settings.temporal_task_queue)
    configure_curation_service(memory_service)

    # Setup stop event if not provided
    if stop_event is None:
        stop_event = asyncio.Event()

    # Start discovery loop in background
    discovery_task = asyncio.create_task(
        _discovery_loop(
            engine=memory_service.engine,
            client=client,
            task_queue=settings.temporal_task_queue,
            stop_event=stop_event,
        )
    )

    # Create and start inbox recovery service
    recovery_service = InboxRecoveryService(
        inbox_store=inbox,
        temporal_client=client,
        task_queue=settings.temporal_task_queue,
        loop_interval_seconds=30.0,
        batch_limit=100,
    )
    await recovery_service.start()

    # Create and run worker
    worker = Worker(
        client,
        task_queue=settings.temporal_task_queue,
        workflows=registered_workflows(),
        activities=registered_activities(),
    )

    try:
        logger.info("Worker running on task queue: %s", settings.temporal_task_queue)
        await worker.run()
    finally:
        # Signal discovery loop to stop
        stop_event.set()

        # Stop recovery service
        try:
            await recovery_service.stop()
        except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
            logger.warning("Failed to stop recovery service: %s", type(e).__name__)

        # Wait for discovery loop to finish
        try:
            await asyncio.wait_for(discovery_task, timeout=5.0)
        except TimeoutError:
            logger.warning("Discovery loop did not stop gracefully")

        # Clean up resources
        try:
            await memory_service.close()
        except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
            logger.warning("Failed to close memory service: %s", type(e).__name__)

        try:
            await runs.store.close()
        except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
            logger.warning("Failed to close store: %s", type(e).__name__)

        logger.info("Worker stopped")


if __name__ == "__main__":
    import sys

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )

    settings = Settings()

    # Handle SIGINT for graceful shutdown
    stop_event = asyncio.Event()

    def signal_handler():
        logger.info("Received shutdown signal")
        stop_event.set()

    try:
        import signal
        signal.signal(signal.SIGINT, lambda s, f: signal_handler())
        signal.signal(signal.SIGTERM, lambda s, f: signal_handler())
    except (OSError, ValueError, TypeError, AttributeError, LookupError):
        # Not available on all platforms - continue without
        pass

    try:
        asyncio.run(main(settings, stop_event))
    except KeyboardInterrupt:
        logger.info("Interrupted")
        sys.exit(0)
