import json
from unittest.mock import patch

from agui_harness.temporal.workflows import AgentThreadWorkflow


def test_continue_as_new_contains_only_stable_recovery_fields():
    instance = AgentThreadWorkflow()
    instance._session_id = "thread-1"
    instance._generation = 3
    instance._pending_interrupt_ids = ["interrupt-1"]
    instance._processed_count = 1000
    instance._transcript = "private transcript"
    instance._credential = "must-not-enter-history"

    with patch(
        "agui_harness.temporal.workflows.workflow.continue_as_new"
    ) as continue_as_new:
        assert instance.continue_as_new_if_needed()

    continue_as_new.assert_called_once_with(
        args=[None, "thread-1", 3, ["interrupt-1"]],
    )
    payload = json.dumps(continue_as_new.call_args.kwargs)
    assert "private transcript" not in payload
    assert "must-not-enter-history" not in payload
    assert "credential" not in payload


def test_continue_as_new_waits_for_queued_events():
    instance = AgentThreadWorkflow()
    instance._processed_count = 1000
    instance._event_queue = [{"event_type": "prompt"}]

    with patch(
        "agui_harness.temporal.workflows.workflow.continue_as_new"
    ) as continue_as_new:
        assert not instance.continue_as_new_if_needed()

    continue_as_new.assert_not_called()
