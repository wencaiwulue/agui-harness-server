from temporalio import activity
from temporalio.exceptions import ApplicationError, CancelledError
from agui_harness.temporal.services import get_services
from agui_harness.domain import RunStatus
from agui_harness.store.fencing import set_fencing_context, FencedExecutionError
from agui_harness.errors import HarnessError


@activity.defn
async def execute_turn(event: dict) -> str:
    """Execute a turn from an inbox event.

    When inbox is configured:
    - Waits for the run to reach terminal status before returning
    - Handles inbox lifecycle with fencing
    - Checks for orphan runs

    When inbox is not configured (legacy mode):
    - Just starts the run and returns immediately

    Args:
        event: The inbox event with event_type, event_id, user_id, payload

    Returns:
        The terminal status string (or immediate status for legacy mode)

    Raises:
        ApplicationError: With non-retryable type for domain errors
    """
    services = get_services()

    # If no inbox configured, use the original simple behavior for backward compatibility
    if services.inbox is None:
        if event["event_type"] in ("prompt", "followup_due", "cron", "webhook"):
            run = await services.runs.start_prompt(
                event["user_id"],
                event["payload"].get("request", {}) if isinstance(event.get("payload"), dict) else event.get("payload", {}),
                event["payload"].get("request_hash", "") if isinstance(event.get("payload"), dict) else "",
            )
        elif event["event_type"] == "resume":
            run = await services.approvals.start_resume(
                event["user_id"],
                event["payload"].get("request", {}) if isinstance(event.get("payload"), dict) else event.get("payload", {}),
                event["payload"].get("request_hash", "") if isinstance(event.get("payload"), dict) else "",
            )
        else:
            # Unsupported event type - non-retryable
            raise ApplicationError(
                f"unsupported event type: {event['event_type']}",
                type="InvalidEventType",
                non_retryable=True,
            )
        return run.status.value

    # Inbox configured - use the full featured behavior with fencing, etc.
    info = activity.info()
    event_id = event.get("event_id")
    workflow_run_id = info.workflow_run_id
    user_id = event.get("user_id")

    # Set fencing context for this activity
    set_fencing_context(event_id, workflow_run_id)

    # Extract request and request_hash from payload
    payload = event.get("payload", {})
    if isinstance(payload, dict):
        request = payload.get("request", {})
        request_hash = payload.get("request_hash", "")
    else:
        request = payload
        request_hash = ""

    # Extract run_id from request
    run_id = None
    if isinstance(request, dict):
        run_id = request.get("runId")

    # First, check if we have an inbox configured
    if event_id is not None:
        # Check for existing run via inbox event
        event_data = await services.inbox.get_event(event_id)
        if event_data and event_data.get("status") in ("done", "error", "cancelled"):
            # Event already completed, don't re-execute
            if event_data.get("status") == "done":
                return RunStatus.SUCCEEDED.value
            elif event_data.get("status") == "cancelled":
                return RunStatus.CANCELLED.value
            else:
                return RunStatus.FAILED.value

        # Mark as running
        try:
            await services.inbox.mark_running(event_id, workflow_run_id)
        except FencedExecutionError:
            # Another worker already claimed this event
            raise ApplicationError(
                "Event already claimed by another workflow",
                type="EVENT_CLAIMED",
                non_retryable=True,
            )

    # Check for orphan run first - only when inbox is configured
    if run_id and services.inbox is not None:
        existing_run = await services.runs.get_run(run_id)
        if existing_run:
            if existing_run.status in (
                RunStatus.SUCCEEDED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
                RunStatus.INTERRUPTED,
            ):
                # Already terminal - just return the status
                if event_id:
                    if existing_run.status == RunStatus.SUCCEEDED:
                        await services.inbox.mark_done(event_id, workflow_run_id)
                    elif existing_run.status == RunStatus.CANCELLED:
                        await services.inbox.mark_cancelled(event_id, workflow_run_id)
                    else:
                        await services.inbox.mark_error(
                            event_id, workflow_run_id, existing_run.error_code or "UNKNOWN"
                        )
                return existing_run.status.value
            elif existing_run.status in (RunStatus.QUEUED, RunStatus.RUNNING):
                # Orphan active run - mark as EXECUTION_UNKNOWN
                await services.runs.handle_orphan_run(run_id, user_id)
                # Don't re-execute - return FAILED
                if event_id:
                    try:
                        await services.inbox.mark_error(event_id, workflow_run_id, "EXECUTION_UNKNOWN")
                    except FencedExecutionError:
                        pass
                return RunStatus.FAILED.value

    # Actually execute the turn
    try:
        if event["event_type"] in ("prompt", "followup_due", "cron", "webhook"):
            run = await services.runs.start_prompt(
                event["user_id"],
                request,
                request_hash,
            )
        elif event["event_type"] == "resume":
            run = await services.approvals.start_resume(
                event["user_id"],
                request,
                request_hash,
            )
        else:
            # Unsupported event type - non-retryable
            raise ApplicationError(
                f"unsupported event type: {event['event_type']}",
                type="InvalidEventType",
                non_retryable=True,
            )

        # If run is already terminal, return immediately
        if run.status in (
            RunStatus.SUCCEEDED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.INTERRUPTED,
        ):
            final_status = run.status.value
        else:
            # Stream until we see a terminal event
            try:
                async for _ in services.runs.stream(run, event["user_id"]):
                    # Check for cancellation while streaming
                    activity.heartbeat()
            except CancelledError:
                # Handle cancellation
                if event_id:
                    try:
                        await services.inbox.mark_cancelled(event_id, workflow_run_id)
                    except FencedExecutionError:
                        pass
                # Cancel the run if possible
                try:
                    await services.approvals.cancel(
                        event["user_id"], run.thread_id, run.id
                    )
                except Exception:
                    pass
                raise

            # Reload the run for final status
            final_run = await services.runs.get_run(run.id)
            final_status = final_run.status.value if final_run else RunStatus.FAILED.value

        # Update inbox to terminal state
        if event_id is not None:
            try:
                if final_status == RunStatus.SUCCEEDED.value:
                    await services.inbox.mark_done(event_id, workflow_run_id)
                elif final_status == RunStatus.CANCELLED.value:
                    await services.inbox.mark_cancelled(event_id, workflow_run_id)
                else:
                    # Get error code from final run if possible
                    error_code = "UNKNOWN"
                    final_run_for_error = await services.runs.get_run(run.id)
                    if final_run_for_error and final_run_for_error.error_code:
                        error_code = final_run_for_error.error_code
                    await services.inbox.mark_error(event_id, workflow_run_id, error_code)
            except FencedExecutionError:
                # Another worker already marked it terminal - okay
                pass

        return final_status

    except HarnessError as e:
        # HarnessError is non-retryable
        if event_id is not None:
            try:
                await services.inbox.mark_error(event_id, workflow_run_id, e.code)
            except FencedExecutionError:
                pass
        raise ApplicationError(
            e.message,
            type=e.code,
            non_retryable=True,
        )
    except FencedExecutionError:
        # Fenced - another worker took over
        raise ApplicationError(
            "Execution fenced - another worker took over",
            type="FENCED",
            non_retryable=True,
        )
    except CancelledError:
        # Handle cancellation at activity level
        if event_id is not None:
            try:
                await services.inbox.mark_cancelled(event_id, workflow_run_id)
            except FencedExecutionError:
                pass
        raise
    except Exception:
        # Unexpected infrastructure errors are retryable
        # But don't leak secrets in the error message
        if event_id is not None:
            try:
                await services.inbox.mark_error(event_id, workflow_run_id, "INTERNAL_ERROR")
            except FencedExecutionError:
                pass
        raise
