import pytest
import pytest_asyncio
import asyncio
from fastapi.testclient import TestClient
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.config import Settings


class FakeClaudeClient:
    def __init__(self):
        self.options = {"setting_sources": [], "strict_mcp_config": True}
        self.permission_results = []
        self._can_use_tool = None
        self._prompt = None
        self._query_started = asyncio.Event()
        self._permission_called = asyncio.Event()

    async def connect(self):
        pass

    async def query(self, prompt):
        self._prompt = prompt
        self._query_started.set()

    async def receive_response(self):
        # Wait for query to be called first
        await self._query_started.wait()

        # Simulate a ToolUseBlock that triggers permission
        if self._can_use_tool:
            # Create a mock context with tool_use_id
            class MockContext:
                tool_use_id = "tool-use-1"

            # Signal that we're about to call permission
            self._permission_called.set()

            # Call the permission callback - this will pause
            result = await self._can_use_tool("test_tool", {"arg": "value"}, MockContext())
            self.permission_results.append(result)

        # Yield a completion event
        class MockResultMessage:
            type = "result"

        yield MockResultMessage()

    async def interrupt(self):
        pass

    async def disconnect(self):
        pass


@pytest.fixture
def fake_claude_client():
    return FakeClaudeClient()


@pytest.fixture
def claude_driver(fake_claude_client, session_spec):
    from agui_harness.runner.drivers.claude_code import ClaudeCodeDriver
    return ClaudeCodeDriver(session_spec, client=fake_claude_client)


@pytest_asyncio.fixture
async def store(tmp_path):
    database = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await database.migrate()
    yield database
    await database.close()


@pytest.fixture
def fake_execution():
    from agui_harness.testing.fakes import FakeExecutionBackend
    return FakeExecutionBackend()


@pytest.fixture
def fake_credentials():
    from agui_harness.testing.fakes import FakeCredentialBroker
    return FakeCredentialBroker()


@pytest.fixture
def workspace_provider():
    from agui_harness.workspace.pvc import PvcWorkspaceProvider
    return PvcWorkspaceProvider(pvc_prefix="ah", named={})


@pytest.fixture
def settings():
    return Settings(per_user_active_runs=2, engine_models={"claude_code": [], "codex": []})


@pytest.fixture
def run_service(store, fake_execution, fake_credentials, workspace_provider, settings):
    from agui_harness.core.run_service import RunService
    return RunService(
        store=store,
        execution=fake_execution,
        credentials=fake_credentials,
        workspace_provider=workspace_provider,
        settings=settings,
    )


@pytest.fixture
def session_spec():
    from datetime import datetime, timedelta, timezone
    from agui_harness.domain import CredentialLease, SessionSpec, Engine
    lease = CredentialLease("fake-lease", "http://litellm", "virtual-token", datetime.now(timezone.utc) + timedelta(minutes=15))
    return SessionSpec("thread-1", "alice", Engine.CLAUDE_CODE, "/workspaces/default", "/home/harness", "ah-user-alice", None, lease)


@pytest.fixture
def approval_service(run_service, store, fake_execution, fake_credentials):
    from agui_harness.core.approval_service import ApprovalService
    return ApprovalService(store=store, runs=run_service, execution=fake_execution, credentials=fake_credentials)


@pytest.fixture
def broker():
    from agui_harness.credentials.litellm import LiteLLMCredentialBroker
    return LiteLLMCredentialBroker("http://litellm:4000", "master-secret")


@pytest.fixture
def client(run_service, approval_service):
    from agui_harness.api.app import create_app
    return TestClient(create_app(runs=run_service, approvals=approval_service))
