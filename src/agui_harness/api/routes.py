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
    raw = body.model_dump(mode="json")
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


@router.post("/v1/threads/{thread_id}/cancel")
async def cancel_thread(thread_id: str, request: Request):
    user_id = current_user(request)
    await request.app.state.approvals.cancel(user_id, thread_id)
    return {"status": "cancelled"}


@router.get("/health")
async def health():
    return {"status": "healthy"}


@router.get("/ready")
async def ready():
    return {"status": "ready"}
