"""Follow-up timer endpoint with durable inbox persistence."""
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Request
from temporalio.exceptions import TemporalError

from agui_harness.api.auth import current_user
from agui_harness.errors import HarnessError
from agui_harness.temporal.client import dispatch_inbox_event
from agui_harness.temporal.requests import (
    generate_server_request_hash,
    normalize_to_run_agent_input,
)
from agui_harness.temporal.workflows import AgentThreadWorkflow, next_followup_time

router = APIRouter()


@router.post("/v1/threads/{thread_id}/followups", status_code=202)
async def create_followup(thread_id: str, body: dict, request: Request):
    """
    Create a follow-up timer.

    Persists the event in the inbox before signalling Temporal.
    Returns 503 TEMPORAL_UNAVAILABLE if event is persisted but can't be signalled.
    """
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None or thread.user_id != user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)

    # Validate required fields
    if "run_at" not in body:
        raise HarnessError("INVALID_SCHEDULE", "run_at is required", 400)
    if "prompt" not in body:
        raise HarnessError("INVALID_SCHEDULE", "prompt is required", 400)

    run_at = body["run_at"]
    prompt = body["prompt"]

    # Validate the schedule
    try:
        next_followup_time(run_at, datetime.now(UTC))
    except ValueError as e:
        raise HarnessError("INVALID_SCHEDULE", str(e), 400)

    # Get source_event_id if provided for idempotency
    source_event_id = body.get("source_event_id")

    # Normalize to RunAgentInput shape and compute hash
    run_id = uuid.uuid4().hex
    normalized_request = normalize_to_run_agent_input(
        prompt=prompt,
        thread_id=thread_id,
        run_id=run_id,
        engine=thread.engine.value,
        workspace=thread.workspace_id,
        model=thread.model
    )
    request_hash = generate_server_request_hash(normalized_request)

    # Create event in inbox first, passing normalized request and run_id
    event_dict, duplicate = await request.app.state.inbox.create_followup_event(
        user_id=user_id,
        thread_id=thread_id,
        run_at=run_at,
        prompt=prompt,
        request_hash=request_hash,
        source_event_id=source_event_id,
        normalized_request=normalized_request,
        run_id=run_id
    )

    # Only dispatch if not duplicate
    if not duplicate:
        try:
            await dispatch_inbox_event(
                request.app.state.temporal_client,
                AgentThreadWorkflow,
                event_dict,
                request.app.state.inbox,
                request.app.state.settings.temporal_task_queue
            )
        except HarnessError:
            # TEMPORAL_UNAVAILABLE - re-raise it (event is safely persisted)
            raise
        except (TemporalError, OSError):
            # Other errors - convert to TEMPORAL_UNAVAILABLE (safe error, no secrets exposed)
            raise HarnessError(
                "TEMPORAL_UNAVAILABLE",
                "event accepted but processing temporarily unavailable",
                503
            )

    return {"accepted": True, "event_id": event_dict["event_id"], "duplicate": duplicate}
