import json
import os
import sqlite3

import pytest
from sqlalchemy import create_engine, text

from agui_harness.store.models import Base
from scripts.migrate_sqlite_to_postgres import migrate


@pytest.fixture
def postgres_url():
    return os.environ.get("AH_TEST_POSTGRES_URL", "postgresql+psycopg://postgres:postgres@localhost:5432/agui_test").replace("+psycopg", "")


@pytest.fixture(autouse=True)
def clean_postgres(postgres_url):
    engine = create_engine(os.environ.get("AH_TEST_POSTGRES_URL", "postgresql+psycopg://postgres:postgres@localhost:5432/agui_test"))
    with engine.connect() as conn:
        for table in reversed(Base.metadata.sorted_tables):
            conn.execute(text(f"DELETE FROM {table.name}"))
        conn.commit()


@pytest.fixture
def source_db(tmp_path):
    source = tmp_path / "source.db"
    db = sqlite3.connect(source)
    engine = create_engine(f"sqlite:///{source}")
    Base.metadata.create_all(engine)
    return source, db


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_preserves_rows_and_event_sequence(source_db, postgres_url):
    source, db = source_db
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 7, 'r1', 'RUN_STARTED', '{}', '2026-01-01')")
    db.commit()

    result = migrate(str(source), postgres_url)
    assert result["threads"] == 1
    assert result["events"] == 1
    assert result["max_event_seq"] == 7


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_json_semantics_no_double_encoding(source_db, postgres_url):
    source, db = source_db
    test_payload = {"key": "value", "number": 42, "list": [1, 2, 3]}
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 1, 'r1', 'TEST_EVENT', ?, '2026-01-01')", (json.dumps(test_payload),))
    db.commit()

    migrate(str(source), postgres_url)

    engine = create_engine(os.environ.get("AH_TEST_POSTGRES_URL", "postgresql+psycopg://postgres:postgres@localhost:5432/agui_test"))
    with engine.connect() as conn:
        result = conn.execute(text("SELECT payload_json FROM events WHERE thread_id = 't1' AND seq = 1"))
        payload = result.scalar()
        assert payload == test_payload


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_idempotent_repeat_success(source_db, postgres_url):
    source, db = source_db
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 7, 'r1', 'RUN_STARTED', '{}', '2026-01-01')")
    db.commit()

    result1 = migrate(str(source), postgres_url)
    result2 = migrate(str(source), postgres_url)

    assert result1 == result2


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_conflicting_content_fails(source_db, postgres_url):
    source, db = source_db
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.commit()

    engine = create_engine(os.environ.get("AH_TEST_POSTGRES_URL", "postgresql+psycopg://postgres:postgres@localhost:5432/agui_test"))
    with engine.connect() as conn:
        conn.execute(text("INSERT INTO threads VALUES ('t1', 'bob', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')"))
        conn.commit()

    with pytest.raises(RuntimeError, match="Value mismatch"):
        migrate(str(source), postgres_url)


@pytest.mark.skipif(not os.environ.get("AH_TEST_POSTGRES_URL"), reason="PostgreSQL not configured")
def test_migration_validates_all_table_counts(source_db, postgres_url):
    source, db = source_db
    db.execute("INSERT INTO threads VALUES ('t1', 'alice', 'default', 'CLAUDE_CODE', NULL, '2026-01-01')")
    db.execute("INSERT INTO threads VALUES ('t2', 'bob', 'default', 'CODEX', NULL, '2026-01-01')")
    db.execute("INSERT INTO runs VALUES ('r1', 't1', 'PROMPT', 'QUEUED', 'hash1', NULL, '2026-01-01', NULL, '2026-01-01')")
    db.execute("INSERT INTO events VALUES ('t1', 1, 'r1', 'RUN_STARTED', '{}', '2026-01-01')")
    db.commit()

    result = migrate(str(source), postgres_url)
    assert result["threads"] == 2
    assert result["runs"] == 1
    assert result["events"] == 1
