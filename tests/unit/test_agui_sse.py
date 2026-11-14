from agui_harness.agui.events import AguiMapper
from agui_harness.agui.sse import SseEncoder
from agui_harness.domain import EngineEvent, StoredEvent


def test_tool_call_and_interrupt_map_to_agui():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("tool_call", {"id": "tc1", "name": "Bash", "input": {"command": "pwd"}}))
    assert [event["type"] for event in events] == ["TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END"]
    assert events[1]["delta"] == '{"command":"pwd"}'


def test_sse_contains_sequence_and_json():
    encoded = SseEncoder.encode(StoredEvent(7, "t1", "r1", "RUN_ERROR", {"type": "RUN_ERROR", "message": "x"}))
    assert encoded == b'id: 7\nevent: RUN_ERROR\ndata: {"type":"RUN_ERROR","message":"x"}\n\n'


def test_text_delta_opens_and_closes_message():
    mapper = AguiMapper("t1", "r1")

    # First text delta should open message
    events1 = mapper.map(EngineEvent("text_delta", {"text": "Hello"}))
    assert [event["type"] for event in events1] == ["TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT"]
    assert events1[0]["messageId"] == "r1-assistant"
    assert events1[0]["role"] == "assistant"
    assert events1[1]["delta"] == "Hello"

    # Second text delta should not open again
    events2 = mapper.map(EngineEvent("text_delta", {"text": " World"}))
    assert [event["type"] for event in events2] == ["TEXT_MESSAGE_CONTENT"]
    assert events2[0]["delta"] == " World"


def test_text_closes_before_tool_call():
    mapper = AguiMapper("t1", "r1")

    # Start with text
    mapper.map(EngineEvent("text_delta", {"text": "Thinking..."}))

    # Tool call should close text first
    events = mapper.map(EngineEvent("tool_call", {"id": "tc1", "name": "Bash", "input": {"command": "pwd"}}))
    assert [event["type"] for event in events] == ["TEXT_MESSAGE_END", "TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END"]


def test_text_closes_before_completed():
    mapper = AguiMapper("t1", "r1")

    # Start with text
    mapper.map(EngineEvent("text_delta", {"text": "Done"}))

    # Completed should close text first
    events = mapper.map(EngineEvent("completed", {}))
    assert [event["type"] for event in events] == ["TEXT_MESSAGE_END", "RUN_FINISHED"]
    assert events[1]["outcome"]["type"] == "success"


def test_text_closes_before_error():
    mapper = AguiMapper("t1", "r1")

    # Start with text
    mapper.map(EngineEvent("text_delta", {"text": "Oops"}))

    # Error should close text first
    events = mapper.map(EngineEvent("error", {"code": "INTERNAL", "message": "Something broke"}))
    assert [event["type"] for event in events] == ["TEXT_MESSAGE_END", "RUN_ERROR"]
    assert events[1]["code"] == "INTERNAL"
    assert events[1]["message"] == "Something broke"


def test_tool_result():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("tool_result", {"id": "tc1", "content": "/home/user"}))
    assert [event["type"] for event in events] == ["TOOL_CALL_RESULT"]
    assert events[0]["toolCallId"] == "tc1"
    assert events[0]["content"] == "/home/user"
    assert events[0]["role"] == "tool"
    assert events[0]["messageId"] == "r1-tool"


def test_approval_requested_with_new_tool_call():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("approval_requested", {
        "interrupt_id": "int1",
        "tool_call": {"id": "tc1", "name": "Bash", "input": {"command": "rm -rf"}},
        "message": "Are you sure?",
        "messages": [{"role": "user", "content": "Delete it"}]
    }))

    # Should include tool call events + snapshot + finished
    assert [event["type"] for event in events] == [
        "TOOL_CALL_START", "TOOL_CALL_ARGS", "TOOL_CALL_END",
        "STATE_SNAPSHOT", "MESSAGES_SNAPSHOT", "RUN_FINISHED"
    ]
    assert events[3]["snapshot"]["threadId"] == "t1"
    assert events[3]["snapshot"]["pendingInterruptIds"] == ["int1"]
    assert events[4]["messages"] == [{"role": "user", "content": "Delete it"}]
    assert events[5]["outcome"]["type"] == "interrupt"
    assert events[5]["outcome"]["interrupts"][0]["id"] == "int1"
    assert events[5]["outcome"]["interrupts"][0]["message"] == "Are you sure?"


def test_approval_requested_with_existing_tool_call():
    mapper = AguiMapper("t1", "r1")

    # First emit tool call
    mapper.map(EngineEvent("tool_call", {"id": "tc1", "name": "Bash", "input": {"command": "rm -rf"}}))

    # Then approval - should NOT repeat tool call events
    events = mapper.map(EngineEvent("approval_requested", {
        "interrupt_id": "int1",
        "tool_call": {"id": "tc1", "name": "Bash", "input": {"command": "rm -rf"}}
    }))

    assert [event["type"] for event in events] == ["STATE_SNAPSHOT", "MESSAGES_SNAPSHOT", "RUN_FINISHED"]


def test_session_ref():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("session_ref", {"reference": "session-123"}))
    assert [event["type"] for event in events] == ["CUSTOM"]
    assert events[0]["name"] == "harness:native_session"
    assert events[0]["value"]["reference"] == "session-123"


def test_usage():
    mapper = AguiMapper("t1", "r1")
    events = mapper.map(EngineEvent("usage", {"input_tokens": 100, "output_tokens": 200}))
    assert [event["type"] for event in events] == ["CUSTOM"]
    assert events[0]["name"] == "harness:usage"
    assert events[0]["value"] == {"input_tokens": 100, "output_tokens": 200}


def test_unknown_event_raises_error():
    mapper = AguiMapper("t1", "r1")
    try:
        mapper.map(EngineEvent("unknown", {}))
        assert False, "Should have raised ValueError"
    except ValueError as e:
        assert "unsupported engine event: unknown" in str(e)
