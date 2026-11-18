from temporalio import activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError, CancelledError
from typing import Any, Dict
from datetime import timedelta

from agui_harness.temporal.services import get_services
from agui_harness.domain import RunStatus
from agui_harness.store.fencing import set_fencing_context, clear_fencing_context, FencedExecutionError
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
        # Extract payload envelope if present
        payload = event.get("payload", {})
        if isinstance(payload, dict) and "request" in payload and "request_hash" in payload:
            # Envelope format: use request and request_hash directly
            request = payload["request"]
            request_hash = payload["request_hash"]
        else:
            # Legacy format: extract from payload directly
            request = payload.get("request", {}) if isinstance(payload, dict) else payload
            request_hash = payload.get("request_hash", "") if isinstance(payload, dict) else ""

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
        elif event["event_type"] == "cancel":
            # Handle cancel event type
            request_obj = request
            if isinstance(request_obj, str):
                request_obj = {}
            thread_id = request_obj.get("thread_id", request_obj.get("threadId"))
            run_id = request_obj.get("run_id", request_obj.get("runId"))
            await services.approvals.cancel(event["user_id"], thread_id, run_id)
            return RunStatus.CANCELLED.value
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

    try:
        # Extract request and request_hash from payload (support envelope format)
        payload = event.get("payload", {}) if isinstance(event.get("payload"), dict) else event.get("payload", {})
        if isinstance(payload, dict) and "request" in payload and "request_hash" in payload:
            # Envelope format: use request and request_hash directly
            request = payload["request"]
            request_hash = payload["request_hash"]
        elif isinstance(payload, dict):
            # Legacy format: extract from payload
            request = payload.get("request", {})
            request_hash = payload.get("request_hash", "")
        else:
            # Direct payload format
            request = payload
            request_hash = ""

        # Get run_id from event first, then from request
        run_id = event.get("run_id")
        if run_id is None and isinstance(request, dict):
            run_id = request.get("run_id", request.get("runId"))

        # First, check if we have an inbox configured
        if event_id is not None:
            # Check for existing run via inbox event
            event_data = await services.inbox.get_event(event_id)
            if event_data:
                status = event_data.get("status")
                if status in ("done", "error", "cancelled"):
                    # Event already completed - return the actual persisted run status
                    if run_id:
                        existing_run = await services.runs.store.get_run(run_id)
                        if existing_run:
                            return existing_run.status.value
                    # Fall back based on inbox status
                    if status == "done":
                        return RunStatus.SUCCEEDED.value
                    elif status == "cancelled":
                        return RunStatus.CANCELLED.value
                    else:
                        return RunStatus.FAILED.value
                elif status in ("dispatched", "running"):
                    # Check if the event is already owned by another workflow
                    event_workflow = event_data.get("workflow_run_id")
                    if event_workflow and event_workflow != workflow_run_id:
                        raise FencedExecutionError(
                            f"Event {event_id} already claimed by workflow {event_workflow}"
                        )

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

        # Handle cancel event type first
        if event["event_type"] == "cancel":
            if isinstance(request, dict):
                thread_id = request.get("thread_id", request.get("threadId"))
            else:
                thread_id = None
            await services.approvals.cancel(user_id, thread_id, run_id)
            if event_id is not None:
                await services.inbox.mark_cancelled(event_id, workflow_run_id)
            return RunStatus.CANCELLED.value

        # Check for orphan run - only if we have a run_id and the run is QUEUED/RUNNING
        orphan_marked = False
        if run_id:
            existing_run = await services.runs.store.get_run(run_id)
            if existing_run:
                if existing_run.status in (
                    RunStatus.SUCCEEDED,
                    RunStatus.FAILED,
                    RunStatus.CANCELLED,
                    RunStatus.INTERRUPTED,
                ):
                    # Already terminal - mark inbox done/cancelled/error appropriately
                    if event_id is not None:
                        try:
                            if existing_run.status == RunStatus.SUCCEEDED:
                                await services.inbox.mark_done(event_id, workflow_run_id)
                            elif existing_run.status == RunStatus.CANCELLED:
                                await services.inbox.mark_cancelled(event_id, workflow_run_id)
                            elif existing_run.status == RunStatus.INTERRUPTED:
                                # INTERRUPTED is a successfully completed inbox event
                                await services.inbox.mark_done(event_id, workflow_run_id)
                            else:
                                await services.inbox.mark_error(
                                    event_id, workflow_run_id, existing_run.error_code or "UNKNOWN"
                                )
                        except FencedExecutionError:
                            pass
                    return existing_run.status.value
                elif existing_run.status in (RunStatus.QUEUED, RunStatus.RUNNING):
                    # Orphan active run - mark as EXECUTION_UNKNOWN
                    await services.runs.handle_orphan_run(run_id, user_id)
                    orphan_marked = True

        # If we just marked an orphan as EXECUTION_UNKNOWN, return that
        if orphan_marked:
            if event_id is not None:
                try:
                    await services.inbox.mark_error(event_id, workflow_run_id, "EXECUTION_UNKNOWN")
                except FencedExecutionError:
                    pass
            return RunStatus.FAILED.value

        # Actually execute the turn
        if event["event_type"] in ("prompt", "followup_due", "cron", "webhook"):
            run = await services.runs.start_prompt(
                user_id,
                request,
                request_hash,
            )
        elif event["event_type"] == "resume":
            run = await services.approvals.start_resume(
                user_id,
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
                async for _ in services.runs.stream(run, user_id):
                    # Check for cancellation while streaming
                    activity.heartbeat()
            except CancelledError:
                # Handle cancellation
                if event_id is not None:
                    try:
                        await services.inbox.mark_cancelled(event_id, workflow_run_id)
                    except FencedExecutionError:
                        pass
                # Cancel the run if possible
                try:
                    await services.approvals.cancel(user_id, run.thread_id, run.id)
                except Exception:
                    pass
                raise

            # Reload the run for final status
            final_run = await services.runs.store.get_run(run.id)
            final_status = final_run.status.value if final_run else RunStatus.FAILED.value

        # Update inbox to terminal state
        if event_id is not None:
            try:
                if final_status == RunStatus.SUCCEEDED.value:
                    await services.inbox.mark_done(event_id, workflow_run_id)
                elif final_status == RunStatus.CANCELLED.value:
                    await services.inbox.mark_cancelled(event_id, workflow_run_id)
                elif final_status == RunStatus.INTERRUPTED.value:
                    # INTERRUPTED is a successfully completed inbox event
                    await services.inbox.mark_done(event_id, workflow_run_id)
                else:
                    # Get error code from final run if possible
                    error_code = "UNKNOWN"
                    final_run_for_error = await services.runs.store.get_run(run.id)
                    if final_run_for_error and final_run_for_error.error_code:
                        error_code = final_run_for_error.error_code
                    await services.inbox.mark_error(event_id, workflow_run_id, error_code)
            except FencedExecutionError:
                # Another worker already marked it terminal - okay
                pass

        return final_status

    except FencedExecutionError:
        # Fenced - another worker took over, don't do any further writes
        raise ApplicationError(
            "Execution fenced - another worker took over",
            type="FENCED",
            non_retryable=True,
        )

    except HarnessError as e:
        # HarnessError is non-retryable - create FAILED run/RUN_ERROR if needed
        from agui_harness.domain import RunKind
        if event_id is not None:
            try:
                if run_id is not None:
                    # Check if run already exists
                    existing_run = await services.runs.store.get_run(run_id)
                    if not existing_run:
                        # Create failed run
                        failed_run = await services.runs.store.create_run(
                            run_id,
                            event["thread_id"],
                            RunKind.RESUME if event["event_type"] == "resume" else RunKind.PROMPT,
                            request_hash
                        )
                        await services.runs.store.set_run_status(run_id, RunStatus.FAILED, e.code)
                        await services.runs.store.append_event(
                            failed_run,
                            "RUN_ERROR",
                            {"type": "RUN_ERROR", "code": e.code, "message": e.message, "threadId": event["thread_id"], "runId": run_id}
                        )
                # Mark inbox error
                await services.inbox.mark_error(event_id, workflow_run_id, e.code)
            except FencedExecutionError:
                pass
        raise ApplicationError(
            e.message,
            type=e.code,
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
        # Unexpected infrastructure exceptions are retryable
        # Do NOT mark inbox terminal first - let the retry happen
        raise

    finally:
        # Always clear fencing context when done
        clear_fencing_context()


@activity.defn
async def publish_cron_event(
    event: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Activity that publishes a cron occurrence by committing it to the inbox.

    Ensures idempotency through source + source_event_id uniqueness. Duplicate
    publication will return duplicate=True, and the workflow should skip signaling.

    If inbox is not configured (legacy mode), returns duplicate=False to allow
    the workflow to proceed with signaling directly.

    Args:
        event: The cron event dict containing:
            - event_id: Unique deterministic event ID for this occurrence
            - event_type: "cron"
            - user_id: Target user ID
            - thread_id: Target thread ID
            - run_id: Run ID for this occurrence
            - source: "cron"
            - source_event_id: Same as event_id (deterministic)
            - payload: The payload envelope with request + request_hash
            - request_hash: The request hash (extracted from payload if missing)

    Returns:
        Dict with keys:
            - event_id: The inbox event ID
            - duplicate: Whether this was a duplicate occurrence
            - status: The current status of the event
    """
    services = get_services()

    # If no inbox configured, return not a duplicate so workflow will signal
    if services.inbox is None:
        activity.logger.info(
            "Inbox not configured, skipping inbox commit for cron occurrence"
        )
        return {
            "event_id": event.get("event_id"),
            "duplicate": False,
            "status": "pending",
        }

    source_event_id = event.get("source_event_id")
    user_id = event.get("user_id")
    thread_id = event.get("thread_id")
    run_id = event.get("run_id")
    payload = event.get("payload", {})

    # Extract request and hash from payload envelope
    if isinstance(payload, dict):
        if "request_hash" in payload:
            request_hash = payload["request_hash"]
        else:
            request_hash = event.get("request_hash", "")
        raw_request = payload.get("request", payload)
    else:
        request_hash = event.get("request_hash", "")
        raw_request = payload

    # Create the inbox event - uses source + source_event_id uniqueness
    try:
        inbox_event, duplicate = await services.inbox.create_cron_event(
            user_id=user_id,
            thread_id=thread_id,
            source_event_id=source_event_id,
            run_id=run_id,
            request_hash=request_hash,
            raw_request=raw_request,
        )
    except HarnessError as e:
        raise ApplicationError(
            e.message,
            type=e.code,
            non_retryable=True
        )
    except Exception as e:
        # Unexpected error - retryable
        raise ApplicationError(
            f"Failed to create cron inbox event: {type(e).__name__}",
            type="InternalError"
        )

    if duplicate:
        activity.logger.info(
            "Cron occurrence %s already published, duplicate",
            source_event_id
        )
    else:
        activity.logger.info(
            "Cron occurrence %s committed to inbox",
            source_event_id
        )

    return {
        "event_id": inbox_event["event_id"],
        "duplicate": duplicate,
        "status": inbox_event["status"],
        "inbox_event": inbox_event,
    }


@activity.defn
async def dispatch_cron_event(inbox_event: Dict[str, Any]) -> None:
    """
    Activity that dispatches a committed cron event via Temporal dispatch.

    This uses the same dispatch_inbox_event path as AG-UI/webhooks, ensuring
    the event is marked as dispatched.

    Args:
        inbox_event: The inbox event from publish_cron_event
    """
    services = get_services()

    # If no inbox or no temporal client, skip dispatch (legacy mode)
    if services.inbox is None or services.temporal_client is None:
        activity.logger.info(
            "Inbox or temporal client not configured, skipping dispatch for cron event %s",
            inbox_event.get("event_id")
        )
        return

    # Dispatch using the same path as AG-UI - import here to avoid circular import
    try:
        from agui_harness.temporal.client import dispatch_inbox_event
        from agui_harness.temporal.workflows import AgentThreadWorkflow

        await dispatch_inbox_event(
            services.temporal_client,
            AgentThreadWorkflow,
            inbox_event,
            services.inbox,
            services.temporal_task_queue,
        )
        activity.logger.info(
            "Dispatched cron event %s",
            inbox_event.get("event_id")
        )
    except HarnessError as e:
        # TEMPORAL_UNAVAILABLE leaves the event as pending for recovery
        if e.code == "TEMPORAL_UNAVAILABLE":
            activity.logger.info(
                "Cron event %s pending dispatch (Temporal unavailable)",
                inbox_event.get("event_id")
            )
            return
        raise ApplicationError(
            e.message,
            type=e.code,
            non_retryable=True
        )
    except Exception as e:
        # Unexpected error - retryable
        raise ApplicationError(
            f"Failed to dispatch cron event: {type(e).__name__}",
            type="InternalError"
        )

