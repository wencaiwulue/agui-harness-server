from types import SimpleNamespace

import pytest

from agui_harness.domain import ToolCall, ToolResult
from agui_harness.errors import HarnessError
from agui_harness.tools.executor import ToolExecutor


class Store:
    def __init__(self):
        self.rows = {}
        self.unknown_calls = []

    async def get_tool_call(self, session_id, call_id):
        return self.rows.get((session_id, call_id))

    async def begin_tool_execution(self, call, token):
        current = self.rows.get((call.session_id, call.id))
        if current is not None and current.status == "SUCCEEDED":
            return current.result
        if current is not None and current.status == "DISPATCHED" and call.mutating:
            raise HarnessError("EXECUTION_UNKNOWN", "tool outcome is unknown", 409)
        self.rows[(call.session_id, call.id)] = SimpleNamespace(status="DISPATCHED", result=None)
        return None

    async def commit_tool_result(self, call, result, token):
        self.rows[(call.session_id, call.id)] = SimpleNamespace(status="SUCCEEDED", result=result)

    async def mark_tool_unknown(self, call, token):
        self.unknown_calls.append(call.id)
        self.rows[(call.session_id, call.id)] = SimpleNamespace(status="UNKNOWN", result=None)


class Provider:
    def __init__(self, fail=False):
        self.calls = 0
        self.fail = fail

    async def execute(self, handle, call):
        self.calls += 1
        if self.fail:
            raise OSError("sandbox lost")
        return ToolResult({"content": [{"type": "text", "text": "ok"}]})


def make_call(mutating=False):
    return ToolCall(
        id="call-1", session_id="s1", turn_id="t1", name="read",
        input={"file_path": "a.txt"}, idempotency_key="s1:call-1",
        mutating=mutating,
    )


@pytest.mark.asyncio
async def test_committed_tool_result_never_executes_twice():
    store = Store()
    provider = Provider()
    executor = ToolExecutor(store, provider)
    call = make_call()
    lease = SimpleNamespace(execution_token="attempt-1")
    first = await executor.execute(call, lease, object())
    second = await executor.execute(call, lease, object())
    assert first == second
    assert provider.calls == 1


@pytest.mark.asyncio
async def test_mutating_dispatch_loss_is_unknown_without_replay():
    store = Store()
    call = make_call(mutating=True)
    store.rows[(call.session_id, call.id)] = SimpleNamespace(status="DISPATCHED", result=None)
    provider = Provider()
    executor = ToolExecutor(store, provider)
    lease = SimpleNamespace(execution_token="attempt-2")
    with pytest.raises(HarnessError) as error:
        await executor.execute(call, lease, object())
    assert error.value.code == "EXECUTION_UNKNOWN"
    assert provider.calls == 0


@pytest.mark.asyncio
async def test_read_only_failure_does_not_mark_unknown():
    store = Store()
    provider = Provider(fail=True)
    executor = ToolExecutor(store, provider)
    call = make_call(mutating=False)
    lease = SimpleNamespace(execution_token="attempt-1")
    with pytest.raises(HarnessError) as error:
        await executor.execute(call, lease, object())
    assert error.value.code == "SANDBOX_UNAVAILABLE"
    assert store.unknown_calls == []


@pytest.mark.asyncio
async def test_mutating_provider_failure_marks_unknown():
    store = Store()
    provider = Provider(fail=True)
    executor = ToolExecutor(store, provider)
    call = make_call(mutating=True)
    lease = SimpleNamespace(execution_token="attempt-1")
    with pytest.raises(HarnessError) as error:
        await executor.execute(call, lease, object())
    assert error.value.code == "EXECUTION_UNKNOWN"
    assert store.unknown_calls == ["call-1"]


@pytest.mark.asyncio
async def test_commit_failure_after_mutating_tool_is_unknown():
    class FailingStore(Store):
        async def commit_tool_result(self, call, result, token):
            raise OSError("database unavailable")

    store = FailingStore()
    executor = ToolExecutor(store, Provider())
    with pytest.raises(HarnessError) as error:
        await executor.execute(make_call(mutating=True), SimpleNamespace(execution_token="attempt-1"), object())
    assert error.value.code == "EXECUTION_UNKNOWN"
    assert store.unknown_calls == ["call-1"]
