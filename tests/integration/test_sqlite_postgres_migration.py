import os
import sqlite3
import pytest
from scripts.migrate_sqlite_to_postgres import migrate


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_preserves_rows_and_event_sequence(tmp_path):
    source = tmp_path / "source.db"
    db = sqlite3.connect(source)
    from sqlalchemy import create_engine
    from agui_harness.store.models import Base
    Base.metadata.create_all(create_engine(f"sqlite:///{source}"))
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 7, 'r1', 'RUN_STARTED', '{}', '2026-01-01')")
    db.commit()
    result = migrate(str(source), os.environ["AH_TEST_POSTGRES_URL"].replace("+psycopg", ""))
    assert result["threads"] == 1
    assert result["events"] == 1
    assert result["max_event_seq"] == 7
