from datetime import datetime, timezone
import pytest


def test_next_cron_time_validation():
    """Test validation of next_cron_time function."""
    from agui_harness.temporal.cron import next_cron_time

    now = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    # Valid case: cron "0 3 * * *" at 2026-01-01T00:00:00Z
    # Next should be same day at 03:00:00 UTC
    next_time, event_id = next_cron_time("0 3 * * *", now, "alice", "t1")
    assert next_time.isoformat() == "2026-01-01T03:00:00+00:00"
    assert next_time.tzinfo == timezone.utc
    assert event_id == "cron:alice:t1:2026-01-01T03:00:00Z"

    # Another valid case: hourly cron
    next_time, event_id = next_cron_time("0 * * * *", now, "alice", "t1")
    assert next_time.isoformat() == "2026-01-01T01:00:00+00:00"
    assert event_id == "cron:alice:t1:2026-01-01T01:00:00Z"

    # Error: invalid cron expression
    with pytest.raises(ValueError, match="invalid cron expression"):
        next_cron_time("not-a-cron", now, "alice", "t1")

    # Error: naive datetime (no timezone in now)
    now_naive = datetime(2026, 1, 1, 0, 0, 0)
    with pytest.raises(ValueError, match="now must be timezone-aware UTC"):
        next_cron_time("0 3 * * *", now_naive, "alice", "t1")

    # Error: non-UTC timezone
    import datetime as dt
    tz = dt.timezone(dt.timedelta(hours=1))
    now_non_utc = datetime(2026, 1, 1, 0, 0, 0, tzinfo=tz)
    with pytest.raises(ValueError, match="now must be timezone-aware UTC"):
        next_cron_time("0 3 * * *", now_non_utc, "alice", "t1")

    # Error: user_id or thread_id contains colon
    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        next_cron_time("0 3 * * *", now, "alice:1", "t1")
    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        next_cron_time("0 3 * * *", now, "alice", "t1:2")
    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        next_cron_time("0 3 * * *", now, "", "t1")
    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        next_cron_time("0 3 * * *", now, "alice", "")


def test_cron_event_id_deterministic():
    """Test that event IDs are deterministic for same cron time."""
    from agui_harness.temporal.cron import next_cron_time

    now = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    # Same inputs give same event ID
    next_time1, event_id1 = next_cron_time("0 3 * * *", now, "alice", "t1")
    next_time2, event_id2 = next_cron_time("0 3 * * *", now, "alice", "t1")

    assert next_time1 == next_time2
    assert event_id1 == event_id2

    # Different user gives different event ID
    next_time3, event_id3 = next_cron_time("0 3 * * *", now, "bob", "t1")
    assert event_id3 != event_id1

    # Different thread gives different event ID
    next_time4, event_id4 = next_cron_time("0 3 * * *", now, "alice", "t2")
    assert event_id4 != event_id1


def test_validate_schedule_id():
    """Test schedule ID validation."""
    from agui_harness.temporal.cron import validate_schedule_id

    # Valid schedule ID
    user_id, thread_id = validate_schedule_id("cron:alice:t1:abc123:def456")
    assert user_id == "alice"
    assert thread_id == "t1"

    # Invalid: wrong format
    with pytest.raises(ValueError, match="invalid schedule ID"):
        validate_schedule_id("not-a-cron-id")

    # Invalid: wrong number of parts
    with pytest.raises(ValueError, match="invalid schedule ID"):
        validate_schedule_id("cron:alice:t1:onlyonepart")

    # Invalid: empty user
    with pytest.raises(ValueError, match="invalid schedule ID"):
        validate_schedule_id("cron::t1:abc:def")

    # Invalid: empty thread
    with pytest.raises(ValueError, match="invalid schedule ID"):
        validate_schedule_id("cron:alice::abc:def")


def test_cron_workflow_id():
    """Test cron workflow ID generation."""
    from agui_harness.temporal.cron import cron_workflow_id

    assert cron_workflow_id("cron:alice:t1:abc:def") == "cron:cron:alice:t1:abc:def"
