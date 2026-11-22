"""Webhook ingestion endpoint with authentication and deduplication."""
import uuid

from fastapi import APIRouter, Request
from temporalio.exceptions import TemporalError

from agui_harness.errors import HarnessError
from agui_harness.store.webhook_sources import token_matches
from agui_harness.temporal.client import dispatch_inbox_event
from agui_harness.temporal.requests import (
    generate_server_request_hash,
    normalize_to_run_agent_input,
)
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
    Raises 503 TEMPORAL_UNAVAILABLE if event is persisted but can't be signalled.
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

    # Normalize to RunAgentInput shape and compute hash (if not provided)
    run_id = uuid.uuid4().hex
    normalized_request = normalize_to_run_agent_input(
        prompt=prompt,
        thread_id=config.thread_id,
        run_id=run_id,
        engine=thread.engine.value,
        workspace=thread.workspace_id,
        model=thread.model
    )

    # If request_hash wasn't provided, compute it
    if not request_hash:
        request_hash = generate_server_request_hash(normalized_request)

    # Create event in inbox first, with normalized request
    event_dict, duplicate = await request.app.state.inbox.create_webhook_event(
        source=source,
        user_id=config.user_id,
        thread_id=config.thread_id,
        source_event_id=source_event_id,
        request_hash=request_hash,
        prompt=prompt,
        normalized_request=normalized_request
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

    return {
        "accepted": True,
        "duplicate": duplicate,
        "event_id": event_dict["event_id"]
    }
