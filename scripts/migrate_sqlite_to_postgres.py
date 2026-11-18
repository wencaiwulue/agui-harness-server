import json
import sqlite3
from datetime import datetime
import psycopg
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row


TABLES = {
    "threads": ["id", "user_id", "workspace_id", "engine", "model", "created_at"],
    "runs": ["id", "thread_id", "kind", "status", "request_hash", "error_code", "created_at", "started_at", "updated_at"],
    "events": ["thread_id", "seq", "run_id", "type", "payload_json", "created_at"],
    "interrupts": ["id", "thread_id", "origin_run_id", "tool_call_id", "engine_ref", "request_json", "response_json", "status", "resolution_run_id", "expires_at", "created_at"],
    "execution_sessions": ["id", "backend_ref", "native_session_ref", "runner_url", "thread_id", "user_id", "engine", "workspace_path", "home_path", "pvc_name", "model", "status", "cleaned_up", "created_at"],
    "credential_leases": ["id", "provider_ref", "endpoint", "expires_at", "revoked", "thread_id", "created_at"],
}
JSON_COLUMNS = {"payload_json", "request_json", "response_json"}
DATETIME_COLUMNS = {"created_at", "started_at", "updated_at", "expires_at"}


def normalize_value(key, value):
    if value is None:
        return None
    if key in JSON_COLUMNS:
        if isinstance(value, (dict, list)):
            return json.dumps(value, sort_keys=True)
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
                return json.dumps(parsed, sort_keys=True)
            except json.JSONDecodeError:
                return value
        return value
    if key in DATETIME_COLUMNS:
        if isinstance(value, str):
            try:
                dt = datetime.fromisoformat(value)
                return dt.isoformat()
            except ValueError:
                return value
        if isinstance(value, datetime):
            return value.isoformat()
        return value
    return value


def migrate(source_path: str, postgres_url: str) -> dict[str, int]:
    # Step 1: Read all source rows
    source = sqlite3.connect(source_path)
    source.row_factory = sqlite3.Row
    try:
        source_data = {}
        for table, columns in TABLES.items():
            rows = source.execute(f"SELECT {','.join(columns)} FROM {table}").fetchall()
            source_data[table] = rows
        source_max_seq = source.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
    finally:
        source.close()

    # Step 2: Connect to Postgres and handle migration
    with psycopg.connect(postgres_url, row_factory=dict_row) as target:
        # Check if target has any data
        target_counts = {}
        for table in TABLES.keys():
            target_counts[table] = target.execute(f"SELECT COUNT(*) FROM {table}").fetchone()["count"]

        if any(count > 0 for count in target_counts.values()):
            # Verify existing data matches source
            for table, columns in TABLES.items():
                if target_counts[table] != len(source_data[table]):
                    raise RuntimeError(f"Row count mismatch for {table}: source={len(source_data[table])}, target={target_counts[table]}")
                target_rows = target.execute(f"SELECT {','.join(columns)} FROM {table}").fetchall()
                for src_row, tgt_row in zip(source_data[table], target_rows):
                    for key in columns:
                        src_val = normalize_value(key, src_row[key])
                        tgt_val = normalize_value(key, tgt_row[key])
                        if src_val != tgt_val:
                            raise RuntimeError(f"Value mismatch for {table}.{key}: source={src_val}, target={tgt_val}")
            # All data matches, return counts
            counts = {table: len(rows) for table, rows in source_data.items()}
            counts["max_event_seq"] = source_max_seq
            return counts
        else:
            # No data in target, perform migration in transaction
            with target.transaction():
                for table, columns in TABLES.items():
                    for row in source_data[table]:
                        values = []
                        for key, value in zip(columns, row):
                            if key in JSON_COLUMNS:
                                if value is None:
                                    values.append(None)
                                elif isinstance(value, str):
                                    # Parse JSON string and wrap in Jsonb
                                    parsed = json.loads(value)
                                    values.append(Jsonb(parsed))
                                else:
                                    # Already parsed (dict/list)
                                    values.append(Jsonb(value))
                            else:
                                values.append(value)
                        placeholders = ",".join(["%s"] * len(columns))
                        target.execute(
                            f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})",
                            values,
                        )

                # Validate row counts after insert
                for table, source_rows in source_data.items():
                    target_count = target.execute(f"SELECT COUNT(*) FROM {table}").fetchone()["count"]
                    if target_count != len(source_rows):
                        raise RuntimeError(f"Row count validation failed for {table}: source={len(source_rows)}, target={target_count}")

                # Validate max event sequence
                target_max_seq = target.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()["coalesce"]
                if target_max_seq != source_max_seq:
                    raise RuntimeError(f"Event sequence validation failed: source={source_max_seq}, target={target_max_seq}")

            # Return counts
            counts = {table: len(rows) for table, rows in source_data.items()}
            counts["max_event_seq"] = source_max_seq
            return counts


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("source")
    parser.add_argument("postgres_url")
    args = parser.parse_args()
    print(migrate(args.source, args.postgres_url))
