import pytest
import pytest_asyncio
from agui_harness.store.sqlite import SQLiteStore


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
def run_service(store, fake_execution, fake_credentials):
    from agui_harness.core.run_service import RunService
    return RunService(store=store, execution=fake_execution, credentials=fake_credentials)


@pytest.fixture
def session_spec():
    from datetime import datetime, timedelta, timezone
    from agui_harness.domain import CredentialLease, SessionSpec, Engine
    lease = CredentialLease("fake-lease", "http://litellm", "virtual-token", datetime.now(timezone.utc) + timedelta(minutes=15))
    return SessionSpec("thread-1", "alice", Engine.CLAUDE_CODE, "/workspaces/default", "/home/harness", "ah-user-alice", None, lease)
