import pytest_asyncio
from agui_harness.store.sqlite import SQLiteStore


@pytest_asyncio.fixture
async def store(tmp_path):
    database = SQLiteStore(f"sqlite+aiosqlite:///{tmp_path}/test.db")
    await database.migrate()
    yield database
    await database.close()
