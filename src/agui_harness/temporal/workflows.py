from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError
from agui_harness.temporal.activities import execute_turn
from agui_harness.domain import RunStatus


@workflow.defn
class AgentThreadWorkflow:
    def __init__(self) -> None:
        self._event_queue: list[dict] = []
        self._last_status: str | None = None
        self._processed_count: int = 0

    @workflow.run
    async def run(self, first_event: dict | None = None) -> None:
        """Persistent workflow that processes events from a queue.

        Workflow stays alive indefinitely, processing events one at a time.
        """
        if first_event is not None:
            self._event_queue.append(first_event)

        while True:
            # Process any queued events
            while self._event_queue:
                event = self._event_queue.pop(0)
                try:
                    status = await workflow.execute_activity(
                        execute_turn,
                        event,
                        start_to_close_timeout=timedelta(hours=1),
                        retry_policy=RetryPolicy(
                            maximum_attempts=0,  # Unlimited attempts for transient failures
                            non_retryable_error_types=["InvalidEventType"],
                        ),
                    )
                    self._last_status = status
                except ActivityError:
                    # Activity failed (including non-retryable invalid event types)
                    self._last_status = RunStatus.FAILED.value
                except CancelledError:
                    # Let cancellation propagate to terminate the workflow
                    raise
                self._processed_count += 1

            # Wait for more events (or workflow cancellation)
            await workflow.wait_condition(lambda: len(self._event_queue) > 0)

    @workflow.signal
    def submit(self, event: dict) -> None:
        """Submit a new event to the workflow queue."""
        self._event_queue.append(event)

    @workflow.query
    def last_status(self) -> str | None:
        """Get the status of the last completed activity."""
        return self._last_status

    @workflow.query
    def processed_event_count(self) -> int:
        """Get the number of events that have been processed."""
        return self._processed_count
