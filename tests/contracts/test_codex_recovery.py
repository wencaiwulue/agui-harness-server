import pytest

from agui_harness.domain import TurnCommand, TurnKind
from agui_harness.harness.factory import CodexHarnessFactory
from agui_harness.runner.drivers.codex import CodexDriver
from tests.contracts.test_codex_driver import FakeJsonRpc


@pytest.mark.asyncio
async def test_codex_continue_resumes_thread_without_replaying_prompt(session_spec):
    fake = FakeJsonRpc(notifications=[{
        "method": "turn/completed",
        "params": {"turn": {"id": "test-turn-1", "status": "completed"}},
    }])
    driver = CodexDriver(session_spec, rpc=fake)
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="thread-native-1", generation=2, execution_token="attempt-2",
    )
    events = [event async for event in driver.run(command)]
    methods = [request["method"] for request in fake.requests]
    assert methods[0] == "initialize"
    assert "thread/resume" in methods
    resume = next(request for request in fake.requests if request["method"] == "thread/resume")
    assert resume["params"]["threadId"] == "thread-native-1"
    turns = [request for request in fake.requests if request["method"] == "turn/start"]
    assert all("original prompt" not in str(turn["params"]) for turn in turns)
    assert events[-1].kind == "completed"


def test_codex_factory_constructs_driver(session_spec):
    factory = CodexHarnessFactory()
    context = type("Context", (), {
        "tenant_id": session_spec.user_id,
        "session_id": session_spec.thread_id,
        "engine": session_spec.engine,
        "model": None,
        "workspace_path": session_spec.workspace_path,
        "home_path": session_spec.home_path,
        "pvc_name": session_spec.pvc_name,
        "native_session_ref": "native-1",
        "generation": 2,
        "execution_token": "attempt-2",
    })()
    driver = factory.create(context, session_spec.lease)
    assert isinstance(driver, CodexDriver)
    assert driver.spec.native_session_ref == "native-1"
    assert driver.spec.execution_token == "attempt-2"
