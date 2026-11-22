import pytest

from agui_harness.temporal.client import start_or_signal, thread_workflow_id


@pytest.mark.asyncio
async def test_start_or_signal_is_idempotent_by_workflow_id():
    class FakeClient:
        def __init__(self):
            self.started = []
            self.signaled = []

        async def start_workflow(self, run, event, *, id, task_queue):
            if self.started:
                from temporalio.exceptions import WorkflowAlreadyStartedError
                raise WorkflowAlreadyStartedError(id, "FakeWorkflow")
            self.started.append((id, event))

        def get_workflow_handle(self, workflow_id):
            async def signal(signal_name, event):
                self.signaled.append((workflow_id, signal_name, event))
            return type("Handle", (), {"signal": staticmethod(signal)})()

    client = FakeClient()
    event = {"event_id": "e1", "user_id": "alice", "thread_id": "t1", "run_id": "r1", "event_type": "prompt"}
    workflow_type = type("FakeWorkflow", (), {"run": lambda event: event})
    await start_or_signal(client, workflow_type, event, "agui-harness")
    await start_or_signal(client, workflow_type, event, "agui-harness")
    assert client.started == [("alice:t1", event)]
    assert client.signaled == [("alice:t1", "submit", event)]
    assert thread_workflow_id("alice", "t1") == "alice:t1"


def test_thread_workflow_id_validates_inputs():
    assert thread_workflow_id("alice", "t1") == "alice:t1"
    assert thread_workflow_id("user-123", "thread-456") == "user-123:thread-456"

    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        thread_workflow_id("", "t1")

    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        thread_workflow_id("alice", "")

    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        thread_workflow_id("alice:bob", "t1")

    with pytest.raises(ValueError, match="user_id and thread_id must be non-empty and cannot contain ':'"):
        thread_workflow_id("alice", "t1:t2")
