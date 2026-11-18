"""Memory Curation Workflow - daily persistent curation at 03:00 UTC.

Workflow runs continuously, sleeping until next 03:00 UTC, then executing
curation with exponential backoff retry policy. Exposes queries to track
curation count and last status.
"""
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError

from agui_harness.memory.curation import next_curation_time, curate_user_memory


@workflow.defn
class MemoryCurationWorkflow:
    """Persistent workflow for daily memory curation at 03:00 UTC."""

    def __init__(self) -> None:
        self._curation_count: int = 0
        self._last_curation_status: str | None = None

    @workflow.run
    async def run(self, user_id: str) -> None:
        """Run continuous daily curation.

        Never returns (except on cancellation). Computes next 03:00 UTC,
        sleeps, executes curation with 30min timeout and exponential backoff,
        then repeats.

        Args:
            user_id: User to curate memories for
        """
        while True:
            # Compute next curation time using workflow.now()
            target = next_curation_time(workflow.now())

            # Sleep until target time (handles cancellation)
            wait_seconds = max(0.0, (target - workflow.now()).total_seconds())
            if wait_seconds > 0:
                await workflow.sleep(wait_seconds)

            # Execute curation activity with retry policy
            try:
                result = await workflow.execute_activity(
                    curate_user_memory,
                    user_id,
                    start_to_close_timeout=timedelta(minutes=30),
                    retry_policy=RetryPolicy(
                        initial_interval=timedelta(seconds=1),
                        backoff_coefficient=2.0,
                        maximum_interval=timedelta(minutes=5),
                        maximum_attempts=0,  # Unlimited
                    ),
                )
                self._last_curation_status = result.status
            except ActivityError:
                self._last_curation_status = "failed"
                # Don't re-raise - continue to next day after retries exhausted
                pass
            except CancelledError:
                # Re-raise cancellation to let workflow terminate
                raise

            # Increment count regardless of success/failure
            self._curation_count += 1

    @workflow.query
    def curation_count(self) -> int:
        """Get total number of curations attempted."""
        return self._curation_count

    @workflow.query
    def last_curation_status(self) -> str | None:
        """Get status of last curation (done/failed or None)."""
        return self._last_curation_status
