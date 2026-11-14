import hashlib
import json
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from agui_harness.agui.sse import SseEncoder, EventStreamer
from agui_harness.api.auth import current_user
from agui_harness.api.schemas import RunAgentInput
from agui_harness.errors import HarnessError

router = APIRouter()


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
        raw["resume"] = body.resume
    request_hash = hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if body.resume:
        run = await request.app.state.approvals.start_resume(user_id, raw, request_hash)
    else:
        run = await request.app.state.runs.start_prompt(user_id, raw, request_hash)

    async def body_stream():
        async for event in request.app.state.runs.stream(run, user_id):
            yield SseEncoder.encode(event)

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
async def get_events_stream(thread_id: str, request: Request):
    user_id = current_user(request)
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None:
        raise HarnessError("NOT_FOUND", "thread not found", 404)
    if thread.user_id != user_id:
        raise HarnessError("FORBIDDEN", "not your thread", 403)

    last_event_id = 0
    last_event_id_header = request.headers.get("Last-Event-ID")
    if last_event_id_header:
        try:
            last_event_id = int(last_event_id_header)
        except ValueError:
            pass

    streamer = EventStreamer(request.app.state.runs.store)

    async def body_stream():
        async for event in streamer.run_events(thread_id, None, last_event_id):
            yield SseEncoder.encode(event)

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
    # Cancel the thread (existing implementation is thread-based)
    await request.app.state.approvals.cancel(user_id, thread_id)
    return {"status": "cancelled"}


@router.get("/healthz")
async def healthz():
    return {"status": "healthy"}


@router.get("/readyz")
async def readyz():
    return {"status": "ready"}
