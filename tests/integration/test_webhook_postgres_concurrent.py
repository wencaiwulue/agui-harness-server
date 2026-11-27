"""Concurrent webhook insert tests using real PostgreSQL database via Docker.

Set AH_RUN_POSTGRES_TESTS=1 to run these tests. Requires Docker to be available.
"""
import asyncio
import os
import subprocess
import time
import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

# Skip all tests unless AH_RUN_POSTGRES_TESTS=1
pytestmark = pytest.mark.skipif(
    os.environ.get("AH_RUN_POSTGRES_TESTS") != "1",
    reason="Set AH_RUN_POSTGRES_TESTS=1 to run PostgreSQL integration tests"
)


@pytest.fixture(scope="module")
def postgres_container():
    """Spin up a throwaway PostgreSQL container with pgvector for testing."""

    container_name = f"agui-harness-test-postgres-{uuid.uuid4().hex[:8]}"
    port = 54321

    print(f"\nStarting PostgreSQL container: {container_name}")

    try:
        # Start container with pgvector/pgvector:pg17
        cmd = [
            "docker", "run", "-d",
            "--name", container_name,
            "-p", f"{port}:5432",
            "-e", "POSTGRES_USER=test",
            "-e", "POSTGRES_PASSWORD=test",
            "-e", "POSTGRES_DB=test",
            "pgvector/pgvector:pg17"
        ]
        subprocess.run(cmd, check=True, capture_output=True)

        # Wait for PostgreSQL to be ready
        print("Waiting for PostgreSQL to be ready...")
        for i in range(30):
            try:
                check_cmd = [
                    "docker", "exec", container_name,
                    "pg_isready", "-U", "test"
                ]
                result = subprocess.run(check_cmd, capture_output=True, text=True, check=False)
                if result.returncode == 0 and "accepting connections" in result.stdout:
                    print("PostgreSQL is ready!")
                    break
            except (OSError, ValueError, TypeError, AttributeError, LookupError, subprocess.SubprocessError):
                pass
            time.sleep(1)
        else:
            raise RuntimeError("PostgreSQL failed to start within 30 seconds")

        # Give it a bit more time
        time.sleep(2)

        yield {"container": container_name, "port": port}

    finally:
        # Cleanup
        print(f"\nCleaning up container: {container_name}")
        try:
            subprocess.run(["docker", "stop", container_name], capture_output=True, check=False)
            subprocess.run(["docker", "rm", container_name], capture_output=True, check=False)
            print("Container cleaned up successfully")
        except (OSError, ValueError, TypeError, AttributeError, LookupError, subprocess.SubprocessError) as e:
            print(f"Warning: cleanup failed: {e}")


@pytest.fixture
async def postgres_store(postgres_container):
    """Create a PostgresStore connected to the test container."""
    from agui_harness.store.postgres import PostgresStore

    port = postgres_container["port"]
    url = f"postgresql+psycopg://test:test@localhost:{port}/test"

    store = PostgresStore(url)
    yield store
    # Cleanup
    await store.close()


@pytest.mark.asyncio
async def test_postgres_concurrent_webhook_inserts(postgres_store):
    """
    Test concurrent identical webhook inserts against real PostgreSQL.

    Verifies:
    - Exactly one row is committed despite concurrent attempts
    - All duplicate responses return the same event_id
    - Event dictionaries have consistent shapes
    """
    from agui_harness.domain import Engine
    from agui_harness.store.inbox import InboxStore

    # Run migrations first
    await postgres_store.migrate()

    # Create thread
    await postgres_store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    inbox = InboxStore(postgres_store)

    # Common parameters for all tasks
    source = "github-concurrent"
    user_id = "alice"
    thread_id = "t1"
    source_event_id = "concurrent-event-12345"
    request_hash = "hash-concurrent"
    prompt = "test concurrent webhook"

    tasks = []

    async def webhook_task(task_id):
        """Single webhook insert task."""
        try:
            result = await inbox.create_webhook_event(
                source=source,
                user_id=user_id,
                thread_id=thread_id,
                source_event_id=source_event_id,
                request_hash=request_hash,
                prompt=prompt
            )
            return (task_id, "success", result)
        except (OSError, ValueError, TypeError, AttributeError, LookupError, SQLAlchemyError) as e:
            return (task_id, "error", str(e))

    # Launch many concurrent tasks
    num_concurrent = 20
    print(f"\nLaunching {num_concurrent} concurrent webhook inserts...")

    for i in range(num_concurrent):
        task = asyncio.create_task(webhook_task(i))
        tasks.append(task)

    # Wait for all to complete
    completed = await asyncio.gather(*tasks, return_exceptions=True)

    # Process results
    success_count = 0
    error_count = 0
    event_ids = set()
    duplicate_flags = []
    first_event_dict = None

    for item in completed:
        if isinstance(item, Exception):
            error_count += 1
            print(f"  Task exception: {item}")
        else:
            task_id, status, result = item
            if status == "success":
                success_count += 1
                event_dict, is_duplicate = result
                event_ids.add(event_dict["event_id"])
                duplicate_flags.append(is_duplicate)

                # Keep track of the first event for comparison
                if first_event_dict is None:
                    first_event_dict = event_dict

                # Verify consistent shape on every result
                assert "event_id" in event_dict
                assert "created_at" in event_dict
                assert event_dict["source_event_id"] == source_event_id
            else:
                error_count += 1
                print(f"  Task {task_id} error: {result}")

    print(f"Results: {success_count} succeeded, {error_count} errored")
    print(f"Unique event_ids found: {len(event_ids)}")
    print(f"Duplicate flags: {duplicate_flags}")

    # Verify no errors - all concurrent inserts should succeed with dedupe
    assert error_count == 0, f"Expected 0 errors, got {error_count}"
    assert success_count == num_concurrent, f"Expected {num_concurrent} successes, got {success_count}"

    # Verify exactly one unique event_id
    assert len(event_ids) == 1, f"Expected exactly 1 unique event_id, got {len(event_ids)}"

    # Exactly one should have duplicate=False (the winner), rest duplicate=True
    assert duplicate_flags.count(False) == 1, f"Expected exactly one non-duplicate, got {duplicate_flags.count(False)}"
    assert duplicate_flags.count(True) == num_concurrent - 1, f"Expected {num_concurrent - 1} duplicates, got {duplicate_flags.count(True)}"

    # Verify database has exactly one row
    async with AsyncSession(postgres_store.engine) as session:
        from agui_harness.store.inbox_models import InboxEventRow
        result = await session.scalars(
            select(InboxEventRow).where(
                InboxEventRow.source == source,
                InboxEventRow.source_event_id == source_event_id
            )
        )
        rows = result.all()
        assert len(rows) == 1, f"Expected exactly 1 row in database, got {len(rows)}"

    print("✓ PostgreSQL concurrent test passed!")


@pytest.mark.asyncio
async def test_postgres_webhook_vs_duplicate_shape_consistency(postgres_store):
    """Test that new insert and duplicate return identical shapes with real timestamps from PostgreSQL."""
    from agui_harness.domain import Engine
    from agui_harness.store.inbox import InboxStore

    await postgres_store.migrate()
    await postgres_store.create_thread("t2", "alice", "ws2", Engine.CLAUDE_CODE, None)

    inbox = InboxStore(postgres_store)

    # First insert
    event1, duplicate1 = await inbox.create_webhook_event(
        source="github-shape",
        user_id="alice",
        thread_id="t2",
        source_event_id="shape-test-pg-1",
        request_hash="hash-pg-shape",
        prompt="test shape pg"
    )
    assert duplicate1 is False

    # Verify PostgreSQL-generated timestamps exist
    assert event1["created_at"] is not None
    assert isinstance(event1["created_at"], str)

    # Duplicate
    event2, duplicate2 = await inbox.create_webhook_event(
        source="github-shape",
        user_id="alice",
        thread_id="t2",
        source_event_id="shape-test-pg-1",
        request_hash="hash-pg-shape",
        prompt="test shape pg duplicate"
    )
    assert duplicate2 is True

    # Verify shape and values match exactly
    assert event2["event_id"] == event1["event_id"]
    assert event2["created_at"] == event1["created_at"]
    assert event2["status"] == event1["status"]
    assert event2["source_event_id"] == event1["source_event_id"]
    assert event2["request_hash"] == event1["request_hash"]

    print("✓ PostgreSQL shape consistency test passed!")
