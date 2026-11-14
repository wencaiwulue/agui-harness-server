import json
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()

def sse(payload):
    return f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"

@app.post("/key/generate")
async def generate(request: Request):
    body = await request.json()
    return {"key": "mock-virtual-key", "key_name": body["key_name"], "expires": "2099-01-01T00:00:00Z"}

@app.post("/key/delete")
async def delete():
    return {"deleted": True}

@app.post("/v1/messages")
async def messages(request: Request):
    body = await request.json()
    approval = "approval" in str(body.get("messages", []))
    async def stream():
        if approval:
            yield sse({"type": "message_start", "message": {"id": "msg-1", "model": "mock", "role": "assistant", "content": []}})
            yield sse({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "toolu-1", "name": "Write", "input": {"file_path": "LIVE_SMOKE.txt", "content": "ok"}}})
            yield sse({"type": "content_block_stop", "index": 0})
            yield sse({"type": "message_delta", "delta": {"stop_reason": "tool_use"}})
        else:
            yield sse({"type": "message_start", "message": {"id": "msg-1", "model": "mock", "role": "assistant", "content": []}})
            yield sse({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "ok"}})
            yield sse({"type": "content_block_stop", "index": 0})
            yield sse({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})
        yield "data: [DONE]\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream")

@app.post("/v1/chat/completions")
async def completions(request: Request):
    body = await request.json()
    approval = "approval" in str(body.get("messages", []))
    async def stream():
        message = {"role": "assistant", "content": None}
        if approval:
            message["tool_calls"] = [{"id": "call-1", "type": "function", "function": {"name": "shell", "arguments": json.dumps({"command": ["/bin/sh", "-c", "printf ok > LIVE_SMOKE.txt"]})}}]
        else:
            message["content"] = "ok"
        yield sse({"id": "chat-1", "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": message, "finish_reason": "tool_calls" if approval else "stop"}]})
        yield "data: [DONE]\n\n"
    return StreamingResponse(stream(), media_type="text/event-stream")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
