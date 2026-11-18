from temporalio.exceptions import WorkflowAlreadyStartedError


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
