import pytest
from claude_agent_sdk.types import ResultMessage

from agui_harness.domain import CONTINUATION_PROMPT, TurnCommand, TurnKind
from agui_harness.harness.factory import ClaudeHarnessFactory
from agui_harness.harness.native_claude import NativeClaudeDriver


class Store:
    project_key = "project"

    def __init__(self):
        self.entries = []
        self.ensure_calls = []
        self.closed = False

    async def ensure_session(self, session_id):
        self.ensure_calls.append(session_id)

    async def append(self, key, entries):
        self.entries.extend(entries)

    async def wait_for_uuid(self, session_id, entry_uuid, *, timeout=10.0):
        return None

    async def close(self):
        self.closed = True


class Sandbox:
    def __init__(self):
        self.closed = False

    async def close(self):
        self.closed = True


class Client:
    def __init__(self):
        self.queries = []

    async def query(self, prompt):
        self.queries.append(prompt)

    async def receive_response(self):
        yield ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1,
            is_error=False, num_turns=1, session_id="native-1",
        )

    async def disconnect(self):
        return None


@pytest.mark.asyncio
async def test_claude_continue_uses_checkpoint_without_duplicate_prompt(session_spec):
    store = Store()
    client = Client()
    driver = NativeClaudeDriver(session_spec, lambda _: store, Sandbox())
    driver.client = client
    command = TurnCommand(
        session_id="s1", turn_id="t2", kind=TurnKind.CONTINUE,
        native_session_ref="native-1", generation=2, execution_token="attempt-2",
    )
    events = [event async for event in driver.run(command)]
    assert driver.options().resume == "native-1"
    assert client.queries == [CONTINUATION_PROMPT]
    assert events[-1].kind == "completed"


@pytest.mark.asyncio
async def test_native_session_is_persisted_before_client_connect(session_spec, monkeypatch):
    store = Store()
    order = []

    class ConnectingClient(Client):
        async def connect(self):
            order.append("connect")

    original_ensure = store.ensure_session

    async def ensure(session_id):
        order.append("ensure")
        await original_ensure(session_id)

    store.ensure_session = ensure
    driver = NativeClaudeDriver(session_spec, lambda _: store, Sandbox())
    client = ConnectingClient()
    monkeypatch.setattr(
        "agui_harness.runner.drivers.claude_code.ClaudeSDKClient",
        lambda options: client,
    )
    await driver.start_session(session_spec)
    assert order == ["ensure", "connect"]
    assert store.ensure_calls == [driver.native_session_id]


def test_claude_factory_constructs_native_driver(session_spec):
    factory = ClaudeHarnessFactory("postgresql+psycopg://test", provider=object())
    context = type("Context", (), {
        "tenant_id": session_spec.user_id,
        "session_id": session_spec.thread_id,
        "engine": session_spec.engine,
        "model": None,
        "workspace_path": session_spec.workspace_path,
        "home_path": session_spec.home_path,
        "pvc_name": session_spec.pvc_name,
        "native_session_ref": None,
        "generation": 1,
        "execution_token": "attempt-1",
    })()
    driver = factory.create(context, session_spec.lease)
    assert isinstance(driver, NativeClaudeDriver)
    assert driver.spec.execution_token == "attempt-1"
