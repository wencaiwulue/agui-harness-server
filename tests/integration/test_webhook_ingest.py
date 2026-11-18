"""Tests for webhook ingestion endpoint."""
import hashlib
import hmac
import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch, AsyncMock
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select


def test_webhook_endpoint_not_found_when_always_on_disabled():
    """Test that webhook endpoint doesn't exist when always_on is disabled."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings

    mock_runs = MagicMock()
    mock_runs.settings = Settings(always_on_enabled=False)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    client = TestClient(app)

    response = client.post("/v1/webhooks/github", json={})
    assert response.status_code in (404, 405)


def test_webhook_endpoint_returns_404_for_unknown_source():
    """Test that unknown source returns safe 404."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_runs = MagicMock()
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {}
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "t1",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer token"}
    )
    assert response.status_code == 404


def test_webhook_endpoint_returns_401_for_invalid_token():
    """Test that invalid token returns safe 401."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_runs = MagicMock()
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "t1",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer wrong-token"}
    )
    assert response.status_code == 401


def test_webhook_endpoint_rejects_forbidden_override_fields():
    """Test that request cannot contain user_id, run_id, engine, workspace, etc."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_runs = MagicMock()
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Try to override user_id
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "t1",
            "request_hash": "hash-1",
            "user_id": "hacker"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400

    # Try to override run_id
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "t1",
            "request_hash": "hash-1",
            "run_id": "malicious-run"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400

    # Try to override engine
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "t1",
            "request_hash": "hash-1",
            "engine": "claude_code"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400


def test_webhook_endpoint_rejects_thread_id_mismatch():
    """Test that thread_id in body must match config.thread_id if present."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource
    from unittest.mock import AsyncMock

    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "alice"

    mock_store = MagicMock()
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Wrong thread_id
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "thread_id": "wrong-thread",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400


def test_webhook_endpoint_validates_required_fields():
    """Test that required fields are validated."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_runs = MagicMock()
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    # Missing source_event_id
    response = client.post(
        "/v1/webhooks/github",
        json={
            "prompt": "test",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400

    # Missing prompt
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400

    # Missing request_hash
    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 400


def test_webhook_endpoint_rejects_404_when_thread_not_exists():
    """Test that thread must exist and belong to configured user."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_store = MagicMock()
    mock_store.get_thread = AsyncMock(return_value=None)

    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 404


def test_webhook_endpoint_rejects_404_when_thread_belongs_to_another_user():
    """Test that thread must belong to the configured user."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource

    mock_thread = MagicMock()
    mock_thread.id = "t1"
    mock_thread.user_id = "bob"  # Wrong user

    mock_store = MagicMock()
    mock_store.get_thread = AsyncMock(return_value=mock_thread)

    mock_runs = MagicMock()
    mock_runs.store = mock_store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.temporal_client = MagicMock()

    client = TestClient(app)

    response = client.post(
        "/v1/webhooks/github",
        json={
            "source_event_id": "evt-1",
            "prompt": "test",
            "request_hash": "hash-1"
        },
        headers={"Authorization": "Bearer correct-token"}
    )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_webhook_accepts_once_and_rejects_duplicates_with_inbox(store):
    """Test that first request creates inbox event, duplicate returns same event_id."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource
    from agui_harness.store.inbox import InboxStore
    from agui_harness.domain import Thread, Engine

    # Create real thread in store
    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    mock_runs = MagicMock()
    mock_runs.store = store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.inbox = InboxStore(store)
    app.state.temporal_client = MagicMock()

    # Patch dispatch_inbox_event to track calls
    signal_calls = []
    async def mock_dispatch_inbox_event(*args, **kwargs):
        signal_calls.append((args, kwargs))

    with patch("agui_harness.api.webhooks.dispatch_inbox_event", side_effect=mock_dispatch_inbox_event):
        client = TestClient(app)

        # First request
        response1 = client.post(
            "/v1/webhooks/github",
            json={
                "source_event_id": "evt-1",
                "prompt": "test prompt",
                "request_hash": "hash-1"
            },
            headers={"Authorization": "Bearer correct-token"}
        )
        assert response1.status_code == 202
        data1 = response1.json()
        assert data1["accepted"] is True
        assert data1["duplicate"] is False
        assert "event_id" in data1
        event_id = data1["event_id"]

        # Verify inbox has the event
        async with AsyncSession(store.engine) as session:
            from agui_harness.store.inbox_models import InboxEventRow
            result = await session.scalars(
                select(InboxEventRow).where(InboxEventRow.event_id == event_id)
            )
            row = result.one_or_none()
            assert row is not None
            assert row.source == "github"
            assert row.source_event_id == "evt-1"
            assert row.status == "pending"

        # Verify signal was sent once
        assert len(signal_calls) == 1

        # Second request (duplicate)
        response2 = client.post(
            "/v1/webhooks/github",
            json={
                "source_event_id": "evt-1",
                "prompt": "test prompt",
                "request_hash": "hash-1"
            },
            headers={"Authorization": "Bearer correct-token"}
        )
        assert response2.status_code == 202
        data2 = response2.json()
        assert data2["accepted"] is True
        assert data2["duplicate"] is True
        assert data2["event_id"] == event_id  # Same event_id

        # Verify only one row exists
        async with AsyncSession(store.engine) as session:
            from agui_harness.store.inbox_models import InboxEventRow
            result = await session.scalars(
                select(InboxEventRow).where(
                    InboxEventRow.source == "github",
                    InboxEventRow.source_event_id == "evt-1"
                )
            )
            rows = result.all()
            assert len(rows) == 1

        # Verify no additional signal
        assert len(signal_calls) == 1


@pytest.mark.asyncio
async def test_inbox_event_shape_consistency(store):
    """Test that new insert and duplicate read return identical dictionary shapes."""
    from agui_harness.store.inbox import InboxStore
    from agui_harness.domain import Engine

    # Create real thread in store
    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    inbox = InboxStore(store)

    # First insert
    event1, duplicate1 = await inbox.create_webhook_event(
        source="github",
        user_id="alice",
        thread_id="t1",
        source_event_id="shape-test-1",
        request_hash="hash-shape",
        prompt="test shape"
    )
    assert duplicate1 is False

    # Verify all fields present and valid
    assert "event_id" in event1
    assert "event_type" in event1
    assert "user_id" in event1
    assert "thread_id" in event1
    assert "run_id" in event1
    assert "source" in event1
    assert "source_event_id" in event1
    assert "request_hash" in event1
    assert "payload_json" in event1
    assert "status" in event1
    assert "available_at" in event1
    assert "created_at" in event1

    # Verify timestamps are properly formatted (not None for new inserts)
    assert event1["created_at"] is not None
    assert isinstance(event1["created_at"], str)

    # Duplicate read
    event2, duplicate2 = await inbox.create_webhook_event(
        source="github",
        user_id="alice",
        thread_id="t1",
        source_event_id="shape-test-1",
        request_hash="hash-shape",
        prompt="test shape"
    )
    assert duplicate2 is True

    # Verify identical shapes and values
    assert event2["event_id"] == event1["event_id"]
    assert event2["source_event_id"] == event1["source_event_id"]
    assert event2["request_hash"] == event1["request_hash"]
    assert event2["status"] == event1["status"]
    assert event2["created_at"] == event1["created_at"]
    assert event2["payload_json"] == event1["payload_json"]


@pytest.mark.asyncio
async def test_followup_event_duplicate_detection(store):
    """Test followup event deduplication with forced collision using explicit source_event_id."""
    from agui_harness.store.inbox import InboxStore
    from agui_harness.domain import Engine
    from datetime import datetime, timedelta, timezone

    # Create real thread in store
    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    inbox = InboxStore(store)

    run_at = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat().replace("+00:00", "Z")

    # First insert
    event1, duplicate1 = await inbox.create_followup_event(
        user_id="alice",
        thread_id="t1",
        run_at=run_at,
        prompt="followup test",
        request_hash="hash-followup",
        source_event_id="fixed-followup-id-123"
    )
    assert duplicate1 is False

    # Attempt duplicate insert with same source_event_id
    event2, duplicate2 = await inbox.create_followup_event(
        user_id="alice",
        thread_id="t1",
        run_at=run_at,
        prompt="followup test (duplicate)",
        request_hash="hash-followup-2",
        source_event_id="fixed-followup-id-123"
    )
    assert duplicate2 is True

    # Verify same event returned
    assert event2["event_id"] == event1["event_id"]

    # Verify only one row in database
    async with AsyncSession(store.engine) as session:
        from agui_harness.store.inbox_models import InboxEventRow
        result = await session.scalars(
            select(InboxEventRow).where(
                InboxEventRow.source == "followup",
                InboxEventRow.source_event_id == "fixed-followup-id-123"
            )
        )
        rows = result.all()
        assert len(rows) == 1


@pytest.mark.asyncio
async def test_webhook_inbox_commit_failure_prevents_signal(store):
    """Test that database failure prevents sending Temporal signal."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource
    from agui_harness.store.inbox import InboxStore
    from agui_harness.domain import Thread, Engine
    from agui_harness.errors import HarnessError

    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    mock_runs = MagicMock()
    mock_runs.store = store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }

    # Make inbox fail on create_webhook_event with a proper HarnessError
    failing_inbox = MagicMock()
    failing_inbox.create_webhook_event = AsyncMock(
        side_effect=HarnessError("INTERNAL_ERROR", "DB down", 500)
    )
    app.state.inbox = failing_inbox
    app.state.temporal_client = MagicMock()

    # Track signal calls
    signal_calls = []
    async def mock_start_or_signal(*args, **kwargs):
        signal_calls.append((args, kwargs))

    with patch("agui_harness.api.webhooks.start_or_signal", side_effect=mock_start_or_signal):
        client = TestClient(app)

        response = client.post(
            "/v1/webhooks/github",
            json={
                "source_event_id": "evt-1",
                "prompt": "test",
                "request_hash": "hash-1"
            },
            headers={"Authorization": "Bearer correct-token"}
        )

        # Should return 500 or similar
        assert response.status_code >= 500
        # No signal sent
        assert len(signal_calls) == 0


@pytest.mark.asyncio
async def test_webhook_signal_failure_returns_error(store):
    """Test that Temporal signal failure returns error but leaves inbox event."""
    from agui_harness.api.app import create_app
    from agui_harness.config import Settings
    from agui_harness.store.webhook_sources import WebhookSource
    from agui_harness.store.inbox import InboxStore
    from agui_harness.domain import Thread, Engine

    await store.create_thread("t1", "alice", "ws1", Engine.CLAUDE_CODE, None)

    mock_runs = MagicMock()
    mock_runs.store = store
    mock_runs.settings = Settings(always_on_enabled=True)
    mock_approvals = MagicMock()

    app = create_app(runs=mock_runs, approvals=mock_approvals)
    app.state.webhook_sources = {
        "github": WebhookSource(
            token_hash=hashlib.sha256(b"correct-token").hexdigest(),
            user_id="alice",
            thread_id="t1"
        )
    }
    app.state.inbox = InboxStore(store)
    app.state.temporal_client = MagicMock()

    # Make start_or_signal fail
    async def mock_start_or_signal(*args, **kwargs):
        raise Exception("Temporal down")

    with patch("agui_harness.api.webhooks.start_or_signal", side_effect=mock_start_or_signal):
        client = TestClient(app)

        response = client.post(
            "/v1/webhooks/github",
            json={
                "source_event_id": "evt-1",
                "prompt": "test",
                "request_hash": "hash-1"
            },
            headers={"Authorization": "Bearer correct-token"}
        )

        # Should return error with TEMPORAL_UNAVAILABLE code
        assert response.status_code == 503
        data = response.json()
        assert data["code"] == "TEMPORAL_UNAVAILABLE"

        # But inbox event should exist
        async with AsyncSession(store.engine) as session:
            from agui_harness.store.inbox_models import InboxEventRow
            result = await session.scalars(
                select(InboxEventRow).where(
                    InboxEventRow.source == "github",
                    InboxEventRow.source_event_id == "evt-1"
                )
            )
            rows = result.all()
            assert len(rows) == 1
            assert rows[0].status == "pending"  # Waiting for recovery
