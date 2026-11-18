"""Follow-up timer endpoint with durable inbox persistence."""
import hashlib
import uuid
from datetime import datetime, timezone
from fastapi import APIRouter, Request
from agui_harness.api.auth import current_user
from agui_harness.temporal.client import start_or_signal
from agui_harness.temporal.workflows import next_followup_time, AgentThreadWorkflow
from agui_harness.errors import HarnessError


router = APIRouter()


@router.post("/v1/threads/{thread_id}/followups", status_code=202)
async def create_followup(thread_id: str, body: dict, request: Request):
    """
    Create a follow-up timer.

    Persists the event in the inbox before signalling Temporal.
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
        next_followup_time(run_at, datetime.now(timezone.utc))
    except ValueError as e:
        raise HarnessError("INVALID_SCHEDULE", str(e), 400)

    # Compute request hash
    request_hash = hashlib.sha256(prompt.encode()).hexdigest()

    # Get inbox store
    inbox = getattr(request.app.state, "inbox", None)
    if inbox is None:
        raise HarnessError("INTERNAL_ERROR", "inbox store not configured", 500)

    # Create event in inbox first (followups don't deduplicate by default)
    event_dict, _ = await inbox.create_followup_event(
        user_id=user_id,
        thread_id=thread_id,
        run_at=run_at,
        prompt=prompt,
        request_hash=request_hash
    )

    # Build the event for Temporal
    temporal_event = {
        "event_id": event_dict["event_id"],
        "event_type": "followup",
        "user_id": user_id,
        "thread_id": thread_id,
        "run_id": event_dict["run_id"],
        "run_at": run_at,
        "payload": {
            "request": prompt,
            "request_hash": request_hash
        }
    }

    # Send to Temporal - if this fails, return an error but event is already in inbox
    try:
        await start_or_signal(
            request.app.state.temporal_client,
            AgentThreadWorkflow,
            temporal_event,
            request.app.state.settings.temporal_task_queue
        )
    except Exception:
        # Return safe error indicating Temporal is unavailable, but event is persisted
        raise HarnessError(
            "TEMPORAL_UNAVAILABLE",
            "event accepted but processing temporarily unavailable",
            503
        )

    return {"accepted": True, "event_id": event_dict["event_id"]}
