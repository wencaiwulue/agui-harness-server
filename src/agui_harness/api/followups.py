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
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None or thread.user_id != user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)

    # Validate required fields
    if "run_at" not in body:
        raise HarnessError("INVALID_SCHEDULE", "run_at is required", 400)
    if "prompt" not in body:
        raise HarnessError("INVALID_SCHEDULE", "prompt is required", 400)

    # Validate the schedule
    try:
        next_followup_time(body["run_at"], datetime.now(timezone.utc))
    except ValueError as e:
        raise HarnessError("INVALID_SCHEDULE", str(e), 400)

    # Create the event
    event_id = uuid.uuid4().hex
    event = {
        "event_id": event_id,
        "event_type": "followup",
        "user_id": user_id,
        "thread_id": thread_id,
        "run_id": uuid.uuid4().hex,
        "run_at": body["run_at"],
        "payload": {
            "request": body["prompt"],
            "request_hash": hashlib.sha256(body["prompt"].encode()).hexdigest(),
        },
    }

    # Send to Temporal workflow
    await start_or_signal(
        request.app.state.temporal_client,
        AgentThreadWorkflow,
        event,
        request.app.state.settings.temporal_task_queue
    )

    return {"accepted": True, "event_id": event_id}
