"""Integration tests for the Session Runner application."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from agui_harness.domain import EngineEvent
from agui_harness.runner.app import _validate_env, create_runner_app
from tests.factories import fake_driver, run_command


def test_runner_requires_token_and_streams_ndjson():
    """Test basic auth and NDJSON streaming."""
    app = create_runner_app(token="runner-secret", driver=fake_driver())
    client = TestClient(app)
    assert client.post("/internal/runs", json=run_command()).status_code == 401
    response = client.post("/internal/runs", json=run_command(), headers={"Authorization": "Bearer runner-secret"})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/x-ndjson"
    assert '"kind":"text_delta"' in response.text
    assert '"kind":"completed"' in response.text


def test_healthz_requires_no_auth():
    """Test healthz endpoint is accessible without auth."""
    app = create_runner_app(token="runner-secret", driver=fake_driver())
    client = TestClient(app)
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_pause_resume_lifecycle():
    """Test approval_requested pauses run and resolve resumes it."""
    events = [
        EngineEvent("text_delta", {"text": "hello"}),
        EngineEvent("approval_requested", {"interrupt_id": "i1", "tool_call": {}}),
    ]
    resume_events = [
        EngineEvent("tool_result", {"id": "tc1", "content": "ok"}),
        EngineEvent("text_delta", {"text": "world"}),
        EngineEvent("completed"),
    ]

    driver = fake_driver()
    driver.events = events
    driver.resume_events = resume_events

    app = create_runner_app(token="secret", driver=driver)
    client = TestClient(app)
    auth = {"Authorization": "Bearer secret"}

    # Start run - should pause on approval_requested
    start_resp = client.post("/internal/runs", json=run_command(), headers=auth)
    assert start_resp.status_code == 200
    assert '"kind":"approval_requested"' in start_resp.text
    assert '"kind":"completed"' not in start_resp.text

    # Resolve approval - should resume
    resolve_resp = client.post("/internal/runs/r1/approvals", json=[], headers=auth)
    assert resolve_resp.status_code == 200
    assert '"kind":"tool_result"' in resolve_resp.text
    assert '"kind":"completed"' in resolve_resp.text


def test_invalid_resume_returns_409():
    """Test resolving a non-paused run returns 409."""
    app = create_runner_app(token="secret", driver=fake_driver())
    client = TestClient(app)
    auth = {"Authorization": "Bearer secret"}

    # Try to resolve without starting first
    resp = client.post("/internal/runs/nonexistent/approvals", json=[], headers=auth)
    assert resp.status_code == 409
    assert resp.json()["error"] == "run is not paused"


def test_cancel_endpoint():
    """Test cancel endpoint works."""
    cancelled = []

    class TrackingFakeDriver(fake_driver().__class__):
        async def cancel(self, run_id: str) -> None:
            cancelled.append(run_id)

    driver = TrackingFakeDriver([EngineEvent("completed")])
    app = create_runner_app(token="secret", driver=driver)
    client = TestClient(app)
    auth = {"Authorization": "Bearer secret"}

    resp = client.post("/internal/runs/r1/cancel", headers=auth)
    assert resp.status_code == 200
    assert resp.json() == {"status": "cancelled"}
    assert cancelled == ["r1"]


def test_driver_identity_preserved():
    """Test same driver instance is used across calls."""
    instances = []

    class TrackingFakeDriver(fake_driver().__class__):
        def __init__(self, events):
            super().__init__(events)
            instances.append(self)
            self.start_count = 0

        async def start_turn(self, command):
            self.start_count += 1
            async for event in super().start_turn(command):
                yield event

    driver = TrackingFakeDriver([EngineEvent("completed")])
    assert len(instances) == 1

    app = create_runner_app(token="secret", driver=driver)
    client = TestClient(app)
    auth = {"Authorization": "Bearer secret"}

    client.post("/internal/runs", json=run_command(), headers=auth)
    client.post("/internal/runs", json={"run_id": "r2", "prompt": "hi"}, headers=auth)

    assert len(instances) == 1
    assert driver.start_count == 2


def test_ndjson_content_type():
    """Test responses have correct content-type."""
    app = create_runner_app(token="secret", driver=fake_driver())
    client = TestClient(app)
    auth = {"Authorization": "Bearer secret"}

    resp = client.post("/internal/runs", json=run_command(), headers=auth)
    assert resp.headers["content-type"] == "application/x-ndjson"


def test_production_driver_factory_selects_claude_code():
    from types import SimpleNamespace

    from agui_harness.domain import Engine
    from agui_harness.runner.app import _driver_for
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver

    assert isinstance(_driver_for(SimpleNamespace(engine=Engine.CLAUDE_CODE, native_session_ref=None)), ClaudeCodeDriver)


def test_production_driver_factory_selects_codex():
    from types import SimpleNamespace

    from agui_harness.domain import Engine
    from agui_harness.runner.app import _driver_for
    from agui_harness.runner.drivers.codex import CodexDriver

    assert isinstance(_driver_for(SimpleNamespace(engine=Engine.CODEX, native_session_ref=None)), CodexDriver)


def test_validate_env_missing_vars(monkeypatch):
    """Test env var validation catches missing vars without exposing values."""
    # Clear env vars that might be set
    env_vars = [
        "AH_THREAD_ID",
        "AH_USER_ID",
        "AH_ENGINE",
        "AH_WORKSPACE_PATH",
        "AH_HOME_PATH",
        "AH_PVC_NAME",
        "UPSTREAM_BASE_URL",
        "UPSTREAM_TOKEN",
        "RUNNER_TOKEN",
    ]
    for var in env_vars:
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(RuntimeError) as excinfo:
        _validate_env()

    msg = str(excinfo.value)
    assert "Missing required environment variables" in msg
    # Should not contain actual values
    assert "=" not in msg
