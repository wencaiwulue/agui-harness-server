import json
import sqlite3
import psycopg


TABLES = {
    "threads": ["id", "user_id", "workspace_id", "engine", "model", "created_at"],
    "runs": ["id", "thread_id", "kind", "status", "request_hash", "error_code", "created_at", "started_at", "updated_at"],
    "events": ["thread_id", "seq", "run_id", "type", "payload_json", "created_at"],
    "interrupts": ["id", "thread_id", "origin_run_id", "tool_call_id", "engine_ref", "request_json", "response_json", "status", "resolution_run_id", "expires_at", "created_at"],
    "execution_sessions": ["id", "backend_ref", "native_session_ref", "runner_url", "thread_id", "user_id", "engine", "workspace_path", "home_path", "pvc_name", "model", "status", "cleaned_up", "created_at"],
    "credential_leases": ["id", "provider_ref", "endpoint", "expires_at", "revoked", "thread_id", "created_at"],
}


def migrate(source_path: str, postgres_url: str) -> dict[str, int]:
    source = sqlite3.connect(source_path)
    source.row_factory = sqlite3.Row
    counts = {}
    with psycopg.connect(postgres_url) as target:
        with target.transaction():
            for table, columns in TABLES.items():
                rows = source.execute(f"SELECT {','.join(columns)} FROM {table}").fetchall()
                counts[table] = len(rows)
                for row in rows:
                    values = [json.dumps(value) if key in {"payload_json", "request_json", "response_json"} else row[key] for key, value in zip(columns, row)]
                    placeholders = ",".join(["%s"] * len(columns))
                    target.execute(
                        f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders}) ON CONFLICT DO NOTHING",
                        values,
                    )
            max_seq = target.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
            source_max = source.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]
            if max_seq != source_max:
                raise RuntimeError("event sequence validation failed")
            counts["max_event_seq"] = max_seq
    source.close()
    return counts


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("source")
    parser.add_argument("postgres_url")
    args = parser.parse_args()
    print(migrate(args.source, args.postgres_url))
