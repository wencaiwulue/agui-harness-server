from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from agui_harness.testing.mock_upstream import app


def test_key_generate_returns_revocation_alias():
    response = TestClient(app).post("/key/generate", json={"key_name": "ah-run-1"})
    assert response.json()["key_alias"] == "ah-run-1"
    response = TestClient(app).post("/key/generate", json={"key_alias": "ah-run-2"})
    assert response.json()["key_alias"] == "ah-run-2"


def test_mock_upstream_healthcheck():
    response = TestClient(app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_anthropic_stream_uses_native_event_frames():
    client = TestClient(app)
    response = client.post("/v1/messages", json={
        "messages": [{"role": "user", "content": "approval"}],
        "stream": True,
    })

    assert response.status_code == 200
    assert "event: content_block_delta" in response.text
    assert '"type":"input_json_delta"' in response.text
    assert "event: message_stop" in response.text
    assert "data: [DONE]" not in response.text


def test_anthropic_non_streaming_retry_returns_json():
    client = TestClient(app)
    response = client.post("/v1/messages", json={
        "messages": [{"role": "user", "content": "approval"}],
        "stream": False,
    })

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    body = response.json()
    assert body["stop_reason"] == "tool_use"
    assert body["content"][0]["type"] == "tool_use"


def test_anthropic_tool_result_completes_turn():
    client = TestClient(app)
    response = client.post("/v1/messages", json={
        "messages": [
            {"role": "user", "content": "approval"},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu-1", "content": "ok"}]},
        ],
        "stream": False,
    })

    assert response.json()["stop_reason"] == "end_turn"
    assert response.json()["content"][0]["type"] == "text"


def test_anthropic_tool_result_can_delay_completion_for_e2e_observation(monkeypatch):
    monkeypatch.setenv("MOCK_POST_TOOL_DELAY_SECONDS", "5")
    sleep = AsyncMock()
    monkeypatch.setattr("agui_harness.testing.mock_upstream.asyncio.sleep", sleep)
    response = TestClient(app).post("/v1/messages", json={
        "messages": [
            {"role": "user", "content": "approval"},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu-1", "content": "ok"}]},
        ],
        "stream": True,
    })
    assert response.status_code == 200
    sleep.assert_awaited_once_with(5.0)


def test_openai_tool_result_completes_turn():
    client = TestClient(app)
    response = client.post("/v1/chat/completions", json={
        "messages": [
            {"role": "user", "content": "approval"},
            {"role": "tool", "tool_call_id": "call-1", "content": "ok"},
        ],
        "stream": True,
    })

    assert '"content":"ok"' in response.text
    assert '"finish_reason":"stop"' in response.text


def test_openai_responses_stream_contains_function_call_lifecycle():
    client = TestClient(app)
    response = client.post("/v1/responses", json={"input": "approval", "stream": True})

    assert response.status_code == 200
    assert '"type":"response.output_item.added"' in response.text
    assert '"type":"response.function_call_arguments.delta"' in response.text
    assert '"type":"response.function_call_arguments.done"' in response.text
    assert '"type":"response.completed"' in response.text


def test_openai_responses_function_output_completes_turn():
    client = TestClient(app)
    response = client.post("/v1/responses", json={
        "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "approval"}]},
            {"type": "function_call_output", "call_id": "call-1", "output": "ok"},
        ],
        "stream": True,
    })

    assert '"type":"response.output_text.delta"' in response.text
    assert '"type":"response.completed"' in response.text
