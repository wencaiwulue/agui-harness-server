import asyncio
from datetime import UTC, datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError
from temporalio.workflow import ActivityHandle

from agui_harness.domain import RunStatus
from agui_harness.temporal.activities import execute_turn

# Temporal raises asyncio.TimeoutError on wait_condition timeout


def next_followup_time(run_at: str, now: datetime) -> datetime:
    """
    Validate and parse a follow-up time.

    Args:
        run_at: RFC3339 timestamp string
        now: Current datetime (must be timezone-aware)

    Returns:
        Timezone-aware UTC datetime for the follow-up

    Raises:
        ValueError: If validation fails
    """
    if now.tzinfo is None:
        raise ValueError("now must include timezone")

    # Parse run_at, handling Z as +00:00
    target_str = run_at.replace("Z", "+00:00")
    target = datetime.fromisoformat(target_str)

    if target.tzinfo is None:
        raise ValueError("run_at must include timezone")

    if target.tzinfo.utcoffset(target) != timedelta(0):
        raise ValueError("run_at must be in UTC")

    if target <= now:
        raise ValueError("run_at must be in the future")

    # Normalize to UTC (though it already should be)
    return target.astimezone(UTC)


@workflow.defn
class AgentThreadWorkflow:
    def __init__(self) -> None:
        self._event_queue: list[dict] = []
        self._last_status: str | None = None
        self._processed_count: int = 0
        self._session_id: str | None = None
        self._generation: int = 1
        self._pending_interrupt_ids: list[str] = []
        # Track pending followups: list of (target_time, original_event)
        self._pending_followups: list[tuple[datetime, dict]] = []
        # Track the currently running activity handle for active cancellation
        self._current_activity_handle: ActivityHandle | None = None
        self._cancel_activity_handle: ActivityHandle | None = None
        # Track whether a cancel is pending (from a cancel event)
        self._cancel_pending: bool = False

    def continue_as_new_if_needed(self) -> bool:
        """Bound history without carrying events, transcripts, or credentials."""
        if (
            self._processed_count < 1000
            or self._event_queue
            or self._pending_followups
            or self._current_activity_handle is not None
            or self._cancel_activity_handle is not None
        ):
            return False
        workflow.continue_as_new(args=[
            None,
            self._session_id,
            self._generation,
            self._pending_interrupt_ids,
        ])
        return True

    @workflow.run
    async def run(
        self,
        first_event: dict | None = None,
        session_id: str | None = None,
        generation: int = 1,
        pending_interrupt_ids: list[str] | None = None,
    ) -> None:
        """Persistent workflow that processes events from a queue.

        Workflow stays alive indefinitely, processing events one at a time.
        Follow-up timers don't block later events from processing.
        Cancel events trigger active cancellation of the current activity.
        """
        self._session_id = session_id
        self._generation = generation
        self._pending_interrupt_ids = pending_interrupt_ids or []
        if first_event is not None:
            self._session_id = first_event["thread_id"]
            self._event_queue.append(first_event)

        while True:
            # Check for due followups first
            now = workflow.now()
            still_pending = []
            for target, event in self._pending_followups:
                if target <= now:
                    due_event = {
                        **event,
                        "event_type": "followup_due",
                        "source": "followup",
                    }
                    self._event_queue.append(due_event)
                else:
                    still_pending.append((target, event))
            self._pending_followups = still_pending

            # Process any queued events
            while self._event_queue:
                event = self._event_queue.pop(0)
                if event["event_type"] == "resume":
                    request = event.get("payload", {}).get("request", {})
                    self._pending_interrupt_ids = (
                        [
                            decision["interrupt_id"]
                            for decision in request.get("resume", [])
                        ]
                        if isinstance(request, dict)
                        else []
                    )

                # Handle followup scheduling specially
                if event["event_type"] == "followup":
                    target = next_followup_time(event["run_at"], workflow.now())
                    self._pending_followups.append((target, event))
                    continue

                # Process normal events - including cancel events
                try:
                    # Start activity with a handle so we can cancel it
                    self._current_activity_handle = workflow.start_activity(
                        execute_turn,
                        event,
                        start_to_close_timeout=timedelta(hours=1),
                        heartbeat_timeout=timedelta(seconds=10),
                        retry_policy=RetryPolicy(
                            maximum_attempts=0,
                            non_retryable_error_types=[
                                "InvalidEventType",
                                "RUN_ID_CONFLICT",
                                "INVALID_ENGINE",
                                "INVALID_MODEL",
                                "FORBIDDEN",
                                "ENGINE_MISMATCH",
                                "INVALID_RESUME",
                                "INTERRUPT_CONFLICT",
                                "INTERRUPT_EXPIRED",
                                "EXECUTION_UNKNOWN",
                                "QUOTA_EXCEEDED",
                                "NOT_FOUND",
                                "INVALID_STATUS",
                                "EVENT_CLAIMED",
                                "FENCED",
                            ],
                        ),
                    )

                    # Wait for the activity to complete
                    status = await self._current_activity_handle
                    self._last_status = status
                    self._cancel_pending = False
                except ActivityError:
                    self._last_status = RunStatus.FAILED.value
                    self._cancel_pending = False
                except CancelledError:
                    if self._cancel_pending:
                        # This was from a cancel event - continue processing, don't terminate workflow
                        self._last_status = RunStatus.CANCELLED.value
                        self._cancel_pending = False
                    else:
                        # Workflow itself was canceled (for cleanup/testing)
                        raise
                finally:
                    self._current_activity_handle = None
                self._processed_count += 1
                if event["event_type"] in {
                    "prompt", "followup_due", "cron", "webhook", "resume",
                }:
                    self._generation += 1
                if self._last_status != RunStatus.INTERRUPTED.value:
                    self._pending_interrupt_ids = []
                if self._cancel_activity_handle is not None:
                    try:
                        self._last_status = await self._cancel_activity_handle
                    except ActivityError:
                        self._last_status = RunStatus.FAILED.value
                    self._processed_count += 1
                    self._cancel_activity_handle = None
                    self._cancel_pending = False

            if self.continue_as_new_if_needed():
                return

            # Wait for something to happen
            # Calculate the timeout based on earliest followup
            timeout = None
            if self._pending_followups:
                earliest = min(t for t, _ in self._pending_followups)
                timeout_seconds = max(0, (earliest - workflow.now()).total_seconds())
                timeout = timedelta(seconds=timeout_seconds)

            # Wait for signal or timeout
            if timeout is not None:
                try:
                    await workflow.wait_condition(
                        lambda: len(self._event_queue) > 0,
                        timeout=timeout
                    )
                except asyncio.TimeoutError:  # noqa: UP041
                    # Timeout is expected
                    pass
            else:
                await workflow.wait_condition(
                    lambda: len(self._event_queue) > 0
                )

    @workflow.signal
    def submit(self, event: dict) -> None:
        """Submit a new event to the workflow queue.

        Cancel events trigger active cancellation of the current activity.
        """
        if event["event_type"] == "cancel" and self._current_activity_handle is not None:
            # Start one out-of-band cancel activity so the backend is released
            # while the main loop is awaiting the current activity.
            self._cancel_pending = True
            if self._cancel_activity_handle is None:
                self._cancel_activity_handle = workflow.start_activity(
                    execute_turn,
                    event,
                    start_to_close_timeout=timedelta(seconds=30),
                )
            self._current_activity_handle.cancel()
        else:
            self._event_queue.append(event)

    @workflow.query
    def last_status(self) -> str | None:
        """Get the status of the last completed activity."""
        return self._last_status

    @workflow.query
    def processed_event_count(self) -> int:
        """Get the number of events that have been processed."""
        return self._processed_count
