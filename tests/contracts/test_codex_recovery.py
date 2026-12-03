import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from agui_harness.domain import ToolCall, ToolResult, TurnCommand, TurnKind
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
    assert resume["params"]["config"]["model_provider"] == "openai-custom"
    turns = [request for request in fake.requests if request["method"] == "turn/start"]
    assert all("original prompt" not in str(turn["params"]) for turn in turns)
    assert events[-1].kind == "completed"


@pytest.mark.asyncio
async def test_codex_continue_commits_external_tool_result_to_native_history(session_spec):
    class Store:
        project_key = "codex-test"

        async def load(self, key):
            return [{
                "path": "sessions/recovered.jsonl",
                "lines": [
                    '{"type":"response_item","payload":{"type":"function_call","call_id":"call-1","name":"exec_command","arguments":"{}"}}',
                ],
            }]

        async def close(self):
            return None

    fake = FakeJsonRpc(notifications=[{
        "method": "turn/completed",
        "params": {"turn": {"id": "test-turn-1", "status": "completed"}},
    }])
    driver = CodexDriver(
        replace(session_spec, native_session_ref="thread-native-1"),
        rpc=fake,
        session_store=Store(),
    )
    call = ToolCall(
        id="call-1",
        session_id="s1",
        turn_id="t1",
        name="exec_command",
        input={"command": "printf ok"},
        idempotency_key="s1:call-1",
        mutating=True,
    )
    await driver.record_tool_result(call, ToolResult({"content": "ok"}))

    events = [event async for event in driver.run(TurnCommand(
        session_id="s1",
        turn_id="t2",
        kind=TurnKind.CONTINUE,
        native_session_ref="thread-native-1",
        generation=2,
        execution_token="attempt-2",
    ))]

    resumes = [
        request for request in fake.requests
        if request["method"] == "thread/resume"
    ]
    assert len(resumes) == 1
    history = resumes[-1]["params"]["history"]
    assert history[-1]["type"] == "function_call_output"
    assert history[-1]["call_id"] == "call-1"
    assert "ok" in history[-1]["output"]
    assert events[-1].kind == "completed"


@pytest.mark.asyncio
async def test_codex_rollout_checkpoint_survives_worker_loss(session_spec):
    class Store:
        project_key = "codex-test"

        def __init__(self):
            self.committed = []

        async def append(self, key, entries):
            self.committed.append((key, entries))

        async def load(self, key):
            return self.committed[-1][1]

        async def close(self):
            return None

    store = Store()
    native_id = str(uuid.uuid4())
    driver = CodexDriver(session_spec, rpc=FakeJsonRpc(), session_store=store)
    driver.thread_id = native_id
    driver.native_session_ref = native_id
    rollout = Path(driver.local_codex_home) / "sessions" / "2026" / "12" / (
        f"rollout-{native_id}.jsonl"
    )
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_text(
        '{"type":"session_meta"}\n'
        '{"type":"response_item","payload":{"type":"message","role":"assistant","content":[]}}\n'
    )

    await driver._convert_notification({
        "id": "request-1",
        "method": "item/commandExecution/requestApproval",
        "params": {"itemId": "call-1", "command": "printf ok"},
    })
    event = await driver.queue.get()
    assert event.kind == "approval_requested"
    assert len(store.committed) == 1
    key, entries = store.committed[0]
    assert key["session_id"] == native_id
    assert entries[0]["type"] == "codex_rollout"
    assert len(entries[0]["lines"]) == 2
    await driver.close()

    rollout.unlink()
    replacement = CodexDriver(
        replace(session_spec, native_session_ref=native_id),
        rpc=FakeJsonRpc(),
        session_store=store,
    )
    await replacement.start_session(replacement.spec)
    assert rollout.read_text() == (
        '{"type":"session_meta"}\n'
        '{"type":"response_item","payload":{"type":"message","role":"assistant","content":[]}}\n'
    )
    await replacement.close()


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
