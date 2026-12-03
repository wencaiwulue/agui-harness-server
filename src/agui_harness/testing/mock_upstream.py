import asyncio
import json
import os
import uuid
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse


def has_tool_result(messages):
    for message in messages:
        if message.get("role") == "tool" or message.get("type") == "function_call_output":
            return True
        content = message.get("content")
        if isinstance(content, list) and any(block.get("type") == "tool_result" for block in content):
            return True
    return False


def requires_approval(messages):
    return not has_tool_result(messages) and "approval" in str(messages)


app = FastAPI()


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}

def sse(payload, event=None):
    event_line = f"event: {event}\n" if event else ""
    return f"{event_line}data: {json.dumps(payload, separators=(',', ':'))}\n\n"

@app.post("/key/generate")
async def generate(request: Request):
    body = await request.json()
    alias = body.get("key_name") or body["key_alias"]
    return {"key": "mock-virtual-key", "key_name": alias, "key_alias": alias, "expires": "2099-01-01T00:00:00Z"}

@app.post("/key/delete")
async def delete():
    return {"deleted": True}

@app.post("/v1/messages")
async def messages(request: Request):
    body = await request.json()
    approval = requires_approval(body.get("messages", []))
    if approval:
        tool_id = f"toolu-{uuid.uuid4().hex}"
        content = [{"type": "tool_use", "id": tool_id, "name": "mcp__workspace__workspace_write", "input": {"file_path": "LIVE_SMOKE.txt", "content": "ok"}}]
        stop_reason = "tool_use"
    else:
        content = [{"type": "text", "text": "ok"}]
        stop_reason = "end_turn"

    if not body.get("stream", False):
        return {
            "id": "msg-1",
            "type": "message",
            "role": "assistant",
            "model": "mock",
            "content": content,
            "stop_reason": stop_reason,
            "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }

    async def stream():
        if has_tool_result(body.get("messages", [])):
            await asyncio.sleep(float(os.environ.get("MOCK_POST_TOOL_DELAY_SECONDS", "0")))
        yield sse({"type": "message_start", "message": {"id": "msg-1", "type": "message", "model": "mock", "role": "assistant", "content": [], "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 0}}}, "message_start")
        block = dict(content[0])
        if approval:
            block["input"] = {}
        else:
            block["text"] = ""
        yield sse({"type": "content_block_start", "index": 0, "content_block": block}, "content_block_start")
        if approval:
            delta = {"type": "input_json_delta", "partial_json": json.dumps(content[0]["input"], separators=(",", ":"))}
        else:
            delta = {"type": "text_delta", "text": "ok"}
        yield sse({"type": "content_block_delta", "index": 0, "delta": delta}, "content_block_delta")
        yield sse({"type": "content_block_stop", "index": 0}, "content_block_stop")
        yield sse({"type": "message_delta", "delta": {"stop_reason": stop_reason, "stop_sequence": None}, "usage": {"output_tokens": 1}}, "message_delta")
        yield sse({"type": "message_stop"}, "message_stop")
    return StreamingResponse(stream(), media_type="text/event-stream")

@app.post("/v1/chat/completions")
async def completions(request: Request):
    body = await request.json()
    approval = requires_approval(body.get("messages", []))
    async def stream():
        message = {"role": "assistant", "content": None}
        if approval:
            message["tool_calls"] = [{"id": f"call-{uuid.uuid4().hex}", "type": "function", "function": {"name": "shell", "arguments": json.dumps({"command": ["/bin/sh", "-c", "printf ok > LIVE_SMOKE.txt"]})}}]
        else:
            message["content"] = "ok"
        yield sse({"id": "chat-1", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": message, "finish_reason": "tool_calls" if approval else "stop"}]})
        yield "data: [DONE]\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream")

@app.post("/v1/responses")
async def responses(request: Request):
    body = await request.json()
    raw_input = body.get("input", [])
    messages = [{"content": raw_input}] if isinstance(raw_input, str) else raw_input
    approval = requires_approval(messages)
    response_id = f"resp-{uuid.uuid4().hex}"
    item: dict[str, Any]
    if approval:
        call_id = f"call-{uuid.uuid4().hex}"
        item = {"id": call_id, "type": "function_call", "call_id": call_id, "name": "exec_command", "arguments": ""}
        arguments = json.dumps({"cmd": "printf ok > LIVE_SMOKE.txt", "workdir": "/workspaces/default", "yield_time_ms": 1000, "sandbox_permissions": "require_escalated", "justification": "Allow writing the smoke-test file?"})
    else:
        content_list: list[dict[str, Any]] = []
        item = {"id": "msg-1", "type": "message", "status": "in_progress", "role": "assistant", "content": content_list}
        arguments = None

    async def stream():
        response = {"id": response_id, "object": "response", "created_at": 0, "status": "in_progress", "model": "mock", "output": []}
        yield sse({"type": "response.created", "response": response})
        yield sse({"type": "response.output_item.added", "output_index": 0, "item": item})
        if approval:
            yield sse({"type": "response.function_call_arguments.delta", "item_id": call_id, "output_index": 0, "delta": arguments})
            completed_item = {**item, "arguments": arguments, "status": "completed"}
            yield sse({"type": "response.function_call_arguments.done", "item_id": call_id, "output_index": 0, "arguments": arguments})
        else:
            yield sse({"type": "response.content_part.added", "item_id": "msg-1", "output_index": 0, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}})
            yield sse({"type": "response.output_text.delta", "item_id": "msg-1", "output_index": 0, "content_index": 0, "delta": "ok"})
            yield sse({"type": "response.output_text.done", "item_id": "msg-1", "output_index": 0, "content_index": 0, "text": "ok"})
            yield sse({"type": "response.content_part.done", "item_id": "msg-1", "output_index": 0, "content_index": 0, "part": {"type": "output_text", "text": "ok", "annotations": []}})
            completed_item = {**item, "status": "completed", "content": [{"type": "output_text", "text": "ok", "annotations": []}]}
        yield sse({"type": "response.output_item.done", "output_index": 0, "item": completed_item})
        final_response = {**response, "status": "completed", "output": [completed_item]}
        yield sse({"type": "response.completed", "response": final_response})

    return StreamingResponse(stream(), media_type="text/event-stream")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
