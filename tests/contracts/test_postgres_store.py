import os

import pytest

from agui_harness.domain import Engine
from agui_harness.store.postgres import PostgresStore


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
@pytest.mark.asyncio
async def test_postgres_store_supports_existing_contract():
    store = PostgresStore(os.environ["AH_TEST_POSTGRES_URL"])
    await store.migrate()
    thread = await store.create_thread("pg-thread", "alice", "default", Engine.CLAUDE_CODE, None)
    assert thread.id == "pg-thread"
    assert (await store.get_thread(thread.id)).user_id == "alice"
    await store.close()
