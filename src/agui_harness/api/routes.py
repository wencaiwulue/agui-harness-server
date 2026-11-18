import hashlib
import json
from fastapi import APIRouter, Request, Query
from fastapi.responses import StreamingResponse
from agui_harness.agui.sse import SseEncoder, EventStreamer
from agui_harness.agui.sse_heartbeat import with_sse_heartbeat
from agui_harness.api.auth import current_user
from agui_harness.api.schemas import RunAgentInput
from agui_harness.errors import HarnessError
from agui_harness.domain import RunStatus, RunKind

router = APIRouter()


def _heartbeat_interval(request: Request) -> float:
    settings = getattr(request.app.state.runs, "settings", None)
    value = getattr(settings, "sse_heartbeat_seconds", 15.0)
    return value if isinstance(value, (int, float)) else 15.0


@router.post("/v1/agui/runs")
async def start_run(body: RunAgentInput, request: Request):
    user_id = current_user(request)
    # Convert to raw dict compatible with existing services
    raw = {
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

    # Always-on mode
    event_type = "resume" if body.resume else "prompt"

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
            # Check inbox for existing event if no Run request_hash
            inbox = getattr(request.app.state, "inbox", None)
            if inbox:
                try:
                    # Look for existing AG-UI event with this run_id
                    existing_event = None
                    async with request.app.state.runs.store.engine.begin() as session:
                        from agui_harness.store.inbox_models import InboxEventRow
                        from sqlalchemy import select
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
                except Exception:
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
    try:
        inbox_event, duplicate = await request.app.state.inbox.create_ag_ui_event(
            user_id=user_id,
            thread_id=body.threadId,
            run_id=body.runId,
            event_type=event_type,
            raw_request=raw
        )
    except HarnessError:
        raise
    except Exception as e:
        # If inbox creation fails with a domain error (like invalid engine),
        # create FAILED run with RUN_ERROR event to terminate the SSE stream
        # First verify thread exists for user
        thread = await request.app.state.runs.store.get_thread(body.threadId)
        if thread is None or thread.user_id != user_id:
            raise HarnessError("FORBIDDEN", "Not your thread", 403)

        # Create FAILED run and RUN_ERROR event only for domain/validation errors
        # For DB/infrastructure errors, just re-raise
        error_code = getattr(e, "code", "INTERNAL_ERROR") if hasattr(e, "code") else "INTERNAL_ERROR"
        try:
            failed_run = await request.app.state.runs.store.create_run(
                body.runId,
                body.threadId,
                RunKind.RESUME if body.resume else RunKind.PROMPT,
                request_hash
            )
            await request.app.state.runs.store.set_run_status(
                body.runId,
                RunStatus.FAILED,
                error_code
            )
            await request.app.state.runs.store.append_event(
                failed_run,
                "RUN_ERROR",
                {
                    "type": "RUN_ERROR",
                    "code": error_code,
                    "message": str(e) if hasattr(e, "message") else "An error occurred"
                }
            )
            # Also mark inbox event as error if it was created
            if hasattr(request.app.state, "inbox") and 'inbox_event' in locals():
                try:
                    await request.app.state.inbox.mark_error(inbox_event["event_id"], None, error_code)
                except Exception:
                    pass
        except Exception:
            pass
        raise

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
            # TEMPORAL_UNAVAILABLE - don't raise, just leave as pending
            # AG-UI can still open SSE and wait for recovery
            pass
        except Exception:
            # Other dispatch errors - leave as pending, don't raise to keep SSE working
            pass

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
        try:
            after_seq = int(last_event_id_header)
        except ValueError:
            pass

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
        # In always-on mode, create cancel inbox event and dispatch
        try:
            # First check if we have an inbox - if not, just call cancel directly
            if hasattr(request.app.state, "inbox"):
                # Create a cancel inbox event
                from agui_harness.temporal.client import dispatch_inbox_event
                from agui_harness.temporal.workflows import AgentThreadWorkflow

                # Create raw cancel request
                cancel_raw = {
                    "threadId": thread_id,
                    "runId": run_id
                }

                inbox_event, duplicate = await request.app.state.inbox.create_ag_ui_event(
                    user_id=user_id,
                    thread_id=thread_id,
                    run_id=run_id,
                    event_type="cancel",
                    raw_request=cancel_raw
                )

                if not duplicate:
                    await dispatch_inbox_event(
                        request.app.state.temporal_client,
                        AgentThreadWorkflow,
                        inbox_event,
                        request.app.state.inbox,
                        request.app.state.settings.temporal_task_queue
                    )
        except Exception:
            # If inbox dispatch fails, fall through to direct cancel
            pass

    # Cancel only this run (always call for backward compatibility)
    await request.app.state.approvals.cancel(user_id, thread_id, run_id)
    return {"status": "cancelled"}


@router.get("/healthz")
async def healthz():
    return {"status": "healthy"}


@router.get("/readyz")
async def readyz():
    return {"status": "ready"}
