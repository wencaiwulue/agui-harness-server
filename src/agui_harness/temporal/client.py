from typing import Any

from temporalio.exceptions import WorkflowAlreadyStartedError

from agui_harness.errors import HarnessError


def thread_workflow_id(user_id: str, thread_id: str) -> str:
    if not user_id or not thread_id or ":" in user_id or ":" in thread_id:
        raise ValueError("user_id and thread_id must be non-empty and cannot contain ':'")
    return f"{user_id}:{thread_id}"


async def start_or_signal(client, workflow_type, event: dict, task_queue: str) -> None:
    workflow_id = thread_workflow_id(event["user_id"], event["thread_id"])
    try:
        await client.start_workflow(
            workflow_type.run,
            event,
            id=workflow_id,
            task_queue=task_queue,
        )
    except WorkflowAlreadyStartedError:
        handle = client.get_workflow_handle(workflow_id)
        await handle.signal("submit", event)


async def dispatch_inbox_event(
    client,
    workflow_type,
    event_dict: dict[str, Any],
    inbox,
    task_queue: str
) -> None:
    """Dispatch an already-committed inbox event to Temporal.

    Calls start_or_signal and then marks the event as dispatched.
    On failure, leaves the event as pending and raises TEMPORAL_UNAVAILABLE.

    mark_dispatched is called WITHOUT assigning a workflow_run_id to avoid
    creating a false fence. The actual fencing happens in mark_running.
    """
    # Build the Temporal event from the inbox event
    # Include source/source_event_id for timer workflows and run_at for delayed events
    temporal_event = {
        "event_id": event_dict["event_id"],
        "event_type": event_dict["event_type"],
        "user_id": event_dict["user_id"],
        "thread_id": event_dict["thread_id"],
        "run_id": event_dict["run_id"],
        "source": event_dict["source"],
        "source_event_id": event_dict["source_event_id"],
        "payload": event_dict["payload_json"]
    }

    # Include run_at from the payload if present (for followup events)
    if isinstance(event_dict["payload_json"], dict) and "run_at" in event_dict["payload_json"]:
        temporal_event["run_at"] = event_dict["payload_json"]["run_at"]

    # Try to dispatch to Temporal
    try:
        await start_or_signal(client, workflow_type, temporal_event, task_queue)
    except Exception:  # noqa: BLE001
        # Never expose exception details - safe error only
        raise HarnessError(
            "TEMPORAL_UNAVAILABLE",
            "Event accepted but processing temporarily unavailable",
            503
        )

    # Mark as dispatched only after successful dispatch
    # Do NOT set workflow_run_id here - that creates a false fence
    await inbox.mark_dispatched(event_dict["event_id"], None)


async def connect_client(settings):
    """Connect to Temporal server with settings."""
    try:
        from temporalio.client import Client
        return await Client.connect(
            settings.temporal_host,
            namespace=settings.temporal_namespace
        )
    except ImportError:
        # For environments without Temporal installed (tests)
        class MockClient:
            async def close(self):
                pass
        return MockClient()
