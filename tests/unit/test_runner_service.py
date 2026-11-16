from dataclasses import replace

import pytest

from agui_harness.domain import ApprovalDecision, EngineEvent, StartRunCommand
from agui_harness.runner.service import RunnerService
from tests.factories import fake_driver


@pytest.mark.asyncio
async def test_start_creates_configured_workspace(session_spec, tmp_path):
    workspace = tmp_path / "empty-pvc" / "default"
    spec = replace(session_spec, workspace_path=str(workspace), home_path=str(tmp_path / "home"))
    service = RunnerService(fake_driver(), spec)

    async for _ in service.start(StartRunCommand("run-1", "hello")):
        pass

    assert workspace.is_dir()
    assert (tmp_path / "home" / ".codex").is_dir()


@pytest.mark.asyncio
async def test_pause_is_recorded_before_client_disconnects(session_spec, tmp_path):
    session_spec = replace(session_spec, workspace_path=str(tmp_path / "workspace"), home_path=str(tmp_path / "home"))
    driver = fake_driver()
    driver.events = [EngineEvent("approval_requested", {
        "interrupt_id": "i1",
        "tool_call": {"id": "tc1", "name": "Write", "input": {}},
    })]
    service = RunnerService(driver, session_spec)
    stream = service.start(StartRunCommand("run-1", "approval"))

    assert (await anext(stream)).kind == "approval_requested"
    await stream.aclose()

    assert "run-1" in service.paused_runs


@pytest.mark.asyncio
async def test_resolve_converts_json_decisions_to_domain_objects(session_spec):
    class TrackingDriver(fake_driver().__class__):
        decisions = None

        async def resolve_approval(self, run_id, decisions):
            self.decisions = decisions
            yield EngineEvent("completed")

    driver = TrackingDriver([])
    service = RunnerService(driver, session_spec)
    service.paused_runs.add("run-1")
    events = [event async for event in service.resolve("run-1", [{
        "interrupt_id": "i1",
        "status": "resolved",
        "approved": True,
        "message": None,
    }])]

    assert events[-1].kind == "completed"
    assert driver.decisions == [ApprovalDecision("i1", "resolved", approved=True, message=None)]
    assert "run-1" not in service.paused_runs


@pytest.mark.asyncio
async def test_repeated_interrupt_keeps_run_paused(session_spec):
    driver = fake_driver()
    driver.resume_events = [EngineEvent("approval_requested", {
        "interrupt_id": "i2",
        "tool_call": {"id": "tc2", "name": "Write", "input": {}},
    })]
    service = RunnerService(driver, session_spec)

    events = [event async for event in service.resolve("run-1", [])]

    assert events[-1].kind == "approval_requested"
    assert "run-1" in service.paused_runs
