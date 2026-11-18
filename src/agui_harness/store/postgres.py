from sqlalchemy import text
from agui_harness.store.sqlite import SQLiteStore
from agui_harness.store.models import Base
from agui_harness.store.inbox_models import InboxEventRow
# Import memory models to register with Base.metadata
from agui_harness.store import memory_models  # noqa: F401


class PostgresStore(SQLiteStore):
    async def migrate(self) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))

            # First create all tables - this is idempotent
            await conn.run_sync(Base.metadata.create_all)

            # Now check if workflow_run_id column exists on inbox_events (for upgrades from old versions)
            result = await conn.execute(text("""
                SELECT column_name FROM information_schema.columns
                WHERE table_name = 'inbox_events' AND column_name = 'workflow_run_id'
            """))
            if not result.fetchone():
                await conn.execute(text("ALTER TABLE inbox_events ADD COLUMN workflow_run_id TEXT"))
                await conn.execute(text("CREATE INDEX IF NOT EXISTS ix_inbox_events_workflow_run_id ON inbox_events(workflow_run_id)"))
