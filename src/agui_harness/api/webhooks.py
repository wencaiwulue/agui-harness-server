"""Webhook ingestion endpoint with authentication and deduplication."""
import hashlib
from fastapi import APIRouter, Request
from agui_harness.errors import HarnessError
from agui_harness.store.webhook_sources import token_matches
from agui_harness.temporal.client import start_or_signal
from agui_harness.temporal.workflows import AgentThreadWorkflow


router = APIRouter()

# Forbidden fields that cannot be in the request body
FORBIDDEN_FIELDS = {
    "user_id", "run_id", "engine", "workspace", "model", "cwd", "network", "sandbox"
}


@router.post("/v1/webhooks/{source}", status_code=202)
async def ingest_webhook(source: str, body: dict, request: Request):
    """
    Ingest a webhook event.

    Returns 202 Accepted for both first delivery and duplicate.
    Returns {"accepted": true, "duplicate": bool, "event_id": str}.
    """
    # Get source configuration
    sources = getattr(request.app.state, "webhook_sources", {})
    config = sources.get(source)
    if config is None:
        raise HarnessError("NOT_FOUND", "webhook source not found", 404)

    # Validate Authorization header
    authorization = request.headers.get("Authorization", "")
    if not authorization.startswith("Bearer "):
        raise HarnessError("UNAUTHORIZED", "invalid authorization header", 401)
    token = authorization[7:]
    if not token_matches(token, config.token_hash):
        raise HarnessError("UNAUTHORIZED", "invalid webhook token", 401)

    # Check for forbidden fields
    forbidden_present = FORBIDDEN_FIELDS & body.keys()
    if forbidden_present:
        raise HarnessError(
            "INVALID_REQUEST",
            f"forbidden fields not allowed: {', '.join(forbidden_present)}",
            400
        )

    # Validate required fields
    source_event_id = body.get("source_event_id")
    prompt = body.get("prompt")
    request_hash = body.get("request_hash")
    body_thread_id = body.get("thread_id")

    if not source_event_id or not isinstance(source_event_id, str):
        raise HarnessError("INVALID_REQUEST", "source_event_id is required", 400)
    if not prompt or not isinstance(prompt, str):
        raise HarnessError("INVALID_REQUEST", "prompt is required", 400)
    if not request_hash or not isinstance(request_hash, str):
        raise HarnessError("INVALID_REQUEST", "request_hash is required", 400)

    # Validate thread_id matches config if provided
    if body_thread_id is not None and body_thread_id != config.thread_id:
        raise HarnessError(
            "INVALID_REQUEST",
            "thread_id must match configured thread or be omitted",
            400
        )

    # Verify the thread exists and belongs to the configured user
    thread = await request.app.state.runs.store.get_thread(config.thread_id)
    if thread is None or thread.user_id != config.user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)

    # Get inbox store
    inbox = getattr(request.app.state, "inbox", None)
    if inbox is None:
        raise HarnessError("INTERNAL_ERROR", "inbox store not configured", 500)

    # Create event in inbox first
    event_dict, duplicate = await inbox.create_webhook_event(
        source=source,
        user_id=config.user_id,
        thread_id=config.thread_id,
        source_event_id=source_event_id,
        request_hash=request_hash,
        prompt=prompt
    )

    # Only signal Temporal if not a duplicate
    if not duplicate:
        # Build the event for Temporal
        temporal_event = {
            "event_id": event_dict["event_id"],
            "event_type": "webhook",
            "user_id": config.user_id,
            "thread_id": config.thread_id,
            "run_id": event_dict["run_id"],
            "source": source,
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
                request.app.state.settings.temporal_task_queue,
            )
        except Exception:
            # Return safe error indicating Temporal is unavailable, but event is persisted
            raise HarnessError(
                "TEMPORAL_UNAVAILABLE",
                "event accepted but processing temporarily unavailable",
                503
            )

    return {
        "accepted": True,
        "duplicate": duplicate,
        "event_id": event_dict["event_id"]
    }
