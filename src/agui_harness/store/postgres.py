from sqlalchemy import text
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.store.models import Base
from agui_harness.store.inbox_models import InboxEventRow


class PostgresStore(SQLiteStore):
    async def migrate(self) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)
