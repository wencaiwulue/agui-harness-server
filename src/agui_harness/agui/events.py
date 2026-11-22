import json

from agui_harness.domain import EngineEvent


class AguiMapper:
    def __init__(self, thread_id: str, run_id: str):
        self.thread_id = thread_id
        self.run_id = run_id
        self.message_id = f"{run_id}-assistant"
        self.text_open = False
        self.tool_calls = set()

    def close_text(self):
        return [{"type": "TEXT_MESSAGE_END", "messageId": self.message_id}] if self.text_open else []

    def map(self, event):
        kind, payload = event.kind, event.payload
        if kind == "text_delta":
            events = [] if self.text_open else [{"type": "TEXT_MESSAGE_START", "messageId": self.message_id, "role": "assistant"}]
            self.text_open = True
            return events + [{"type": "TEXT_MESSAGE_CONTENT", "messageId": self.message_id, "delta": payload["text"]}]
        if kind == "tool_call":
            self.tool_calls.add(payload["id"])
            return self.close_text() + [
                {"type": "TOOL_CALL_START", "toolCallId": payload["id"], "toolCallName": payload["name"]},
                {"type": "TOOL_CALL_ARGS", "toolCallId": payload["id"], "delta": json.dumps(payload["input"], separators=(",", ":"))},
                {"type": "TOOL_CALL_END", "toolCallId": payload["id"]},
            ]
        if kind == "tool_result":
            return [{"type": "TOOL_CALL_RESULT", "messageId": f"{self.run_id}-tool", "toolCallId": payload["id"], "content": payload["content"], "role": "tool"}]
        if kind == "approval_requested":
            call = payload["tool_call"]
            interrupt = {"id": payload["interrupt_id"], "reason": "tool_call", "message": payload.get("message", "Approve tool call?"), "toolCallId": call["id"], "responseSchema": {"type": "object", "properties": {"approved": {"type": "boolean"}}, "required": ["approved"]}}
            tool_events = [] if call["id"] in self.tool_calls else self.map(EngineEvent("tool_call", call))
            return tool_events + [
                {"type": "STATE_SNAPSHOT", "snapshot": {"threadId": self.thread_id, "pendingInterruptIds": [interrupt["id"]]}},
                {"type": "MESSAGES_SNAPSHOT", "messages": payload.get("messages", [])},
                {"type": "RUN_FINISHED", "threadId": self.thread_id, "runId": self.run_id, "outcome": {"type": "interrupt", "interrupts": [interrupt]}},
            ]
        if kind == "session_ref":
            return [{"type": "CUSTOM", "name": "harness:native_session", "value": {"reference": payload["reference"]}}]
        if kind == "usage":
            return [{"type": "CUSTOM", "name": "harness:usage", "value": payload}]
        if kind == "completed":
            return self.close_text() + [{"type": "RUN_FINISHED", "threadId": self.thread_id, "runId": self.run_id, "outcome": {"type": "success"}}]
        if kind == "error":
            return self.close_text() + [{"type": "RUN_ERROR", "threadId": self.thread_id, "runId": self.run_id, "code": payload["code"], "message": payload["message"]}]
        raise ValueError(f"unsupported engine event: {kind}")
