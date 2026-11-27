"""InboxRecoveryService: Background loop that publishes pending inbox events.

Recovers pending events that were committed but not yet dispatched (e.g., during
temporary Temporal unavailability, or after a restart). Dispatches them safely,
only marking events as dispatched when successfully sent to Temporal.
"""
import asyncio
import logging
from typing import Any

from temporalio.client import Client

from agui_harness.errors import HarnessError
from agui_harness.store.inbox import InboxStore
from agui_harness.temporal.client import dispatch_inbox_event
from agui_harness.temporal.workflows import AgentThreadWorkflow

# Logger with no sensitive information
logger = logging.getLogger(__name__)


class InboxRecoveryService:
    """
    Service that recovers and dispatches pending inbox events in a background loop.

    Runs alongside curation discovery in the production worker. Dispatches pending
    events through dispatch_inbox_event, marks only successful deliveries, and
    retries failures on later passes with safe logs.
    """

    def __init__(
        self,
        inbox_store: InboxStore,
        temporal_client: Client,
        task_queue: str,
        loop_interval_seconds: float = 30.0,
        batch_limit: int = 100,
    ):
        """
        Initialize the recovery service.

        Args:
            inbox_store: The inbox store to use
            temporal_client: The Temporal client to use for dispatch
            task_queue: The task queue for workflow dispatch
            loop_interval_seconds: How long to wait between recovery passes
            batch_limit: Maximum number of events to process per pass
        """
        self.inbox_store = inbox_store
        self.temporal_client = temporal_client
        self.task_queue = task_queue
        self.loop_interval_seconds = loop_interval_seconds
        self.batch_limit = batch_limit
        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start the background recovery loop."""
        if self._task is not None and not self._task.done():
            logger.warning("InboxRecoveryService already running")
            return

        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run_loop())
        logger.info("InboxRecoveryService started")

    async def stop(self) -> None:
        """Stop the background recovery loop gracefully."""
        if self._stop_event is not None:
            self._stop_event.set()

        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=10.0)
                logger.info("InboxRecoveryService stopped gracefully")
            except TimeoutError:
                logger.warning("InboxRecoveryService stop timed out, canceling task")
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass
                except (OSError, ValueError, TypeError, AttributeError, LookupError):
                    logger.exception("Error while canceling InboxRecoveryService")
            except (OSError, ValueError, TypeError, AttributeError, LookupError):
                logger.exception("Error while stopping InboxRecoveryService")

    async def _run_loop(self) -> None:
        """Main recovery loop: periodically list and dispatch pending events."""
        while self._stop_event and not self._stop_event.is_set():
            try:
                await self._recover_one_pass()
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                # Log safely without exposing sensitive details or stack traces
                logger.warning(
                    "Recovery pass failed: %s",
                    type(e).__name__
                )

            # Wait for interval or stop signal
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.loop_interval_seconds
                )
            except TimeoutError:
                # Timeout is expected - continue loop
                pass

    async def _recover_one_pass(self) -> None:
        """
        Run one recovery pass: list pending events and try to dispatch them.

        Events are processed in order of available_at (nulls first) then created_at.
        Followups are dispatched even if their available_at hasn't been reached yet
        to ensure their workflow timer gets scheduled.
        """
        pending = await self.inbox_store.list_pending(limit=self.batch_limit)

        if not pending:
            logger.debug("No pending events to recover in this pass")
            return

        logger.info("Recovering %d pending events", len(pending))

        success_count = 0
        fail_count = 0

        for event in pending:
            try:
                await self._recover_one_event(event)
                success_count += 1
            except HarnessError as e:
                # Non-retryable errors - log but keep going
                logger.warning(
                    "Failed to recover event %s (non-retryable): %s",
                    event["event_id"],
                    e.code
                )
                fail_count += 1
            except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
                # Retryable errors - log but keep going for other events
                logger.warning(
                    "Failed to recover event %s (will retry later): %s",
                    event["event_id"],
                    type(e).__name__
                )
                fail_count += 1

        logger.info(
            "Recovery pass complete: %d succeeded, %d failed",
            success_count, fail_count
        )

    async def _recover_one_event(self, event: dict[str, Any]) -> None:
        """
        Recover a single pending event by dispatching it.

        Uses the same dispatch_inbox_event as the API endpoints, which marks the
        event as dispatched only when successfully sent to Temporal.

        Args:
            event: The pending event dict

        Raises:
            Exception if dispatch fails
        """
        event_id = event["event_id"]
        logger.debug("Recovering event: %s", event_id)

        # Dispatch the event - this will mark it as dispatched on success
        await dispatch_inbox_event(
            self.temporal_client,
            AgentThreadWorkflow,
            event,
            self.inbox_store,
            self.task_queue
        )

        logger.debug("Successfully recovered event: %s", event_id)
