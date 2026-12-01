import contextlib
import hashlib
import json
from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse
from temporalio.exceptions import TemporalError

from agui_harness.agui.sse import EventStreamer, SseEncoder
from agui_harness.agui.sse_heartbeat import with_sse_heartbeat
from agui_harness.api.auth import current_user
from agui_harness.api.schemas import RunAgentInput
from agui_harness.domain import Engine, RunStatus
from agui_harness.errors import HarnessError

router = APIRouter()


def _heartbeat_interval(request: Request) -> float:
    settings = getattr(request.app.state.runs, "settings", None)
    value = getattr(settings, "sse_heartbeat_seconds", 15.0)
    return value if isinstance(value, (int, float)) else 15.0


@router.post("/v1/agui/runs")
async def start_run(body: RunAgentInput, request: Request):
    user_id = current_user(request)
    if body.forwardedProps.engine == Engine.CODEX.value:
        raise HarnessError("INVALID_ENGINE", "Codex is not available in the native Claude architecture", 400)
    # Convert to raw dict compatible with existing services
    raw: dict[str, Any] = {
        "threadId": body.threadId,
        "runId": body.runId,
        "messages": body.messages,
        "forwardedProps": body.forwardedProps.model_dump(mode="json"),
    }
    if body.resume is not None:
        raw["resume"] = []
        for decision in body.resume:
            if "interruptId" not in decision:
                raise HarnessError("INVALID_RESUME", "interruptId is required", 400)
            raw["resume"].append({**decision, "interrupt_id": decision["interruptId"]})
    request_hash = hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    # Check if always-on mode is enabled
    settings = getattr(request.app.state.settings, "always_on_enabled", False) if hasattr(request.app.state, "settings") else False

    if not settings:
        # Legacy mode - preserve existing behavior exactly
        if body.resume:
            run = await request.app.state.approvals.start_resume(user_id, raw, request_hash)
        else:
            run = await request.app.state.runs.start_prompt(user_id, raw, request_hash)

        async def event_stream():
            async for event in request.app.state.runs.stream(run, user_id):
                yield SseEncoder.encode(event)

        async def body_stream():
            async for chunk in with_sse_heartbeat(event_stream(), interval=_heartbeat_interval(request)):
                yield chunk

        return StreamingResponse(
            body_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no"
            }
        )

    # Always-on mode - REQUIRE dependencies to be present, no silent fallback
    # Verify inbox and temporal_client exist before proceeding
    if not hasattr(request.app.state, "inbox") or request.app.state.inbox is None:
        raise HarnessError(
            "INTERNAL_ERROR",
            "Server configuration error: inbox not available",
            500
        )
    if not hasattr(request.app.state, "temporal_client") or request.app.state.temporal_client is None:
        raise HarnessError(
            "TEMPORAL_UNAVAILABLE",
            "Temporal client not available",
            503
        )

    event_type = "resume" if body.resume else "prompt"

    # Create thread if it doesn't exist
    thread = await request.app.state.runs.store.get_thread(body.threadId)
    if thread is None:
        # New thread - engine is required!
        engine_str = body.forwardedProps.engine
        if engine_str is None:
            raise HarnessError("INVALID_ENGINE", "Engine is required for new threads", 400)
        try:
            engine = Engine(engine_str)
        except ValueError:
            raise HarnessError("INVALID_ENGINE", f"Invalid engine: {engine_str}", 400)
        # Validate model against engine allowlist
        model = body.forwardedProps.model
        allowed_models = request.app.state.settings.engine_models.get(engine_str, [])
        if model is not None and allowed_models and model not in allowed_models:
            raise HarnessError("INVALID_MODEL", f"Model {model} not allowed for engine {engine_str}", 400)
        # Resolve workspace
        workspace_name = body.forwardedProps.workspace or "default"
        workspace = request.app.state.runs.workspace_provider.resolve(user_id, workspace_name)
        thread = await request.app.state.runs.store.create_thread(body.threadId, user_id, workspace.id, engine, model)
    else:
        # Existing thread - validate ownership
        if thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)

    # Check if this run already exists
    existing_run = await request.app.state.runs.store.get_run(body.runId)
    if existing_run is not None:
        # Verify ownership AND thread_id match
        thread = await request.app.state.runs.store.get_thread(body.threadId)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)
        if existing_run.thread_id != body.threadId:
            raise HarnessError("RUN_ID_CONFLICT", "Run ID belongs to a different thread", 409)

        # Verify request_hash matches if not terminal yet
        if existing_run.status not in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.INTERRUPTED):
            # First check existing_run.request_hash (primary source)
            if existing_run.request_hash != request_hash:
                raise HarnessError("RUN_ID_CONFLICT", "Run ID already exists with different request", 409)
            # If no request_hash on run (backward compatibility), check inbox
            inbox = getattr(request.app.state, "inbox", None)
            if inbox:
                try:
                    # Look for existing AG-UI event with this run_id
                    existing_event = None
                    async with request.app.state.runs.store.engine.begin() as session:
                        from sqlalchemy import select

                        from agui_harness.store.inbox_models import InboxEventRow
                        result = await session.execute(
                            select(InboxEventRow).where(
                                InboxEventRow.source == "agui",
                                InboxEventRow.source_event_id == body.runId
                            )
                        )
                        row = result.scalar_one_or_none()
                        if row:
                            existing_event = row
                    if existing_event and existing_event.request_hash != request_hash:
                        raise HarnessError("RUN_ID_CONFLICT", "Run ID already exists with different request", 409)
                except (OSError, ValueError, TypeError, AttributeError, LookupError):
                    pass

        # If already terminal, just replay without creating inbox
        if existing_run.status in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.INTERRUPTED):
            async def event_stream():
                streamer = EventStreamer(request.app.state.runs.store)
                async for event in streamer.run_events(body.threadId, body.runId, after=0):
                    yield SseEncoder.encode(event)

            async def body_stream():
                async for chunk in with_sse_heartbeat(event_stream(), interval=_heartbeat_interval(request)):
                    yield chunk

            return StreamingResponse(
                body_stream(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no"
                }
            )

    # First try to create inbox event (commit before signal)
    inbox_event, duplicate = await request.app.state.inbox.create_ag_ui_event(
        user_id=user_id,
        thread_id=body.threadId,
        run_id=body.runId,
        event_type=event_type,
        raw_request=raw
    )

    if not duplicate:
        # Only dispatch if not duplicate
        try:
            from agui_harness.temporal.client import dispatch_inbox_event
            from agui_harness.temporal.workflows import AgentThreadWorkflow

            await dispatch_inbox_event(
                request.app.state.temporal_client,
                AgentThreadWorkflow,
                inbox_event,
                request.app.state.inbox,
                request.app.state.settings.temporal_task_queue
            )
        except HarnessError:
            raise
        except (TemporalError, OSError):
            raise HarnessError(
                "TEMPORAL_UNAVAILABLE",
                "Event accepted but processing temporarily unavailable",
                503,
            ) from None

    # If we don't have a Run yet, stream via EventStreamer with thread_id/run_id
    if existing_run is None:
        existing_run = await request.app.state.runs.store.get_run(body.runId)

    if existing_run is not None:
        async def event_stream():
            async for event in request.app.state.runs.stream(existing_run, user_id):
                yield SseEncoder.encode(event)

        async def body_stream():
            async for chunk in with_sse_heartbeat(event_stream(), interval=_heartbeat_interval(request)):
                yield chunk

        return StreamingResponse(
            body_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no"
            }
        )
    else:
        # No Run object yet - stream via EventStreamer directly
        async def event_stream():
            streamer = EventStreamer(request.app.state.runs.store)
            async for event in streamer.run_events(body.threadId, body.runId, after=0):
                yield SseEncoder.encode(event)

        async def body_stream():
            async for chunk in with_sse_heartbeat(event_stream(), interval=_heartbeat_interval(request)):
                yield chunk

        return StreamingResponse(
            body_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no"
            }
        )


@router.get("/v1/threads/{thread_id}")
async def get_thread(thread_id: str, request: Request):
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    if thread.user_id != user_id:
        raise HarnessError("FORBIDDEN", "not your thread", 403)
    return {
        "id": thread.id,
        "user_id": thread.user_id,
        "workspace_id": thread.workspace_id,
        "engine": thread.engine.value,
        "model": thread.model
    }


@router.get("/v1/threads/{thread_id}/events/stream")
async def get_events_stream(
    thread_id: str,
    request: Request,
    after: int = Query(0, description="Start after this sequence number")
):
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    if thread.user_id != user_id:
        raise HarnessError("FORBIDDEN", "not your thread", 403)

    # Last-Event-ID header takes precedence over query parameter
    after_seq = after
    last_event_id_header = request.headers.get("Last-Event-ID")
    if last_event_id_header:
        with contextlib.suppress(ValueError):
            after_seq = int(last_event_id_header)

    streamer = EventStreamer(request.app.state.runs.store)

    async def event_stream():
        async for event in streamer.run_events(thread_id, None, after_seq):
            yield SseEncoder.encode(event)

    async def body_stream():
        async for chunk in with_sse_heartbeat(event_stream(), interval=_heartbeat_interval(request)):
            yield chunk

    return StreamingResponse(
        body_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no"
        }
    )


@router.post("/v1/threads/{thread_id}/runs/{run_id}/cancel")
async def cancel_run(thread_id: str, run_id: str, request: Request):
    user_id = current_user(request)
    # Validate thread ownership
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    if thread.user_id != user_id:
        raise HarnessError("FORBIDDEN", "not your thread", 403)
    # Validate run belongs to thread
    run = await request.app.state.runs.store.get_run(run_id)
    if run is None:
        raise HarnessError("NOT_FOUND", "run not found", 404)
    if run.thread_id != thread_id:
        raise HarnessError("FORBIDDEN", "run does not belong to thread", 403)

    # Check if always-on mode is enabled
    settings = getattr(request.app.state.settings, "always_on_enabled", False) if hasattr(request.app.state, "settings") else False

    if settings:
        # Always-on mode - REQUIRE dependencies to be present, no silent fallback
        if not hasattr(request.app.state, "inbox") or request.app.state.inbox is None:
            raise HarnessError(
                "INTERNAL_ERROR",
                "Server configuration error: inbox not available",
                500
            )
        if not hasattr(request.app.state, "temporal_client") or request.app.state.temporal_client is None:
            raise HarnessError(
                "TEMPORAL_UNAVAILABLE",
                "Temporal client not available",
                503
            )

        # Always-on mode: use inbox event with deterministic source_event_id
        from agui_harness.temporal.client import dispatch_inbox_event
        from agui_harness.temporal.workflows import AgentThreadWorkflow

        # Create raw cancel request
        cancel_raw = {
            "threadId": thread_id,
            "runId": run_id
        }

        # Create cancel inbox event (idempotent via deterministic source_event_id)
        inbox_event, duplicate = await request.app.state.inbox.create_ag_ui_event(
            user_id=user_id,
            thread_id=thread_id,
            run_id=run_id,
            event_type="cancel",
            raw_request=cancel_raw
        )

        if not duplicate:
            # Dispatch only if not duplicate
            await dispatch_inbox_event(
                request.app.state.temporal_client,
                AgentThreadWorkflow,
                inbox_event,
                request.app.state.inbox,
                request.app.state.settings.temporal_task_queue
            )

        # Always-on mode returns 202 Accepted
        from fastapi.responses import JSONResponse
        return JSONResponse(content={"status": "accepted"}, status_code=202)

    # Legacy mode: Cancel only this run (direct cancel)
    await request.app.state.approvals.cancel(user_id, thread_id, run_id)
    return {"status": "cancelled"}


@router.get("/healthz")
async def healthz():
    return {"status": "healthy"}


@router.get("/readyz")
async def readyz():
    return {"status": "ready"}
