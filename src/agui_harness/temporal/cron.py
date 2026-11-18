from datetime import datetime, timedelta, timezone
from temporalio import workflow
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from agui_harness.temporal.workflows import AgentThreadWorkflow
from agui_harness.temporal.client import thread_workflow_id, start_or_signal
from agui_harness.temporal.requests import normalize_to_run_agent_input, generate_server_request_hash
from agui_harness.temporal.activities import publish_cron_event, dispatch_cron_event

with workflow.unsafe.imports_passed_through():
    from croniter import croniter


def next_cron_time(expression: str, now: datetime, user_id: str, thread_id: str) -> tuple[datetime, str]:
    """
    Calculate next cron time and generate deterministic event ID.

    Args:
        expression: Cron expression (UTC)
        now: Current time (must be timezone-aware UTC)
        user_id: User ID
        thread_id: Thread ID

    Returns:
        Tuple of (next_time, event_id) where event_id is deterministic

    Raises:
        ValueError: If validation fails
    """
    # Validate cron expression
    if not croniter.is_valid(expression):
        raise ValueError("invalid cron expression")

    # Validate now is timezone-aware UTC
    if now.tzinfo is None or now.tzinfo.utcoffset(now) != timedelta(0):
        raise ValueError("now must be timezone-aware UTC")

    # Validate user_id and thread_id
    if not user_id or not thread_id or ":" in user_id or ":" in thread_id:
        raise ValueError("user_id and thread_id must be non-empty and cannot contain ':'")

    # Calculate next time (croniter returns datetime in same timezone as now)
    next_time = croniter(expression, now).get_next(datetime)
    if next_time.tzinfo is None:
        next_time = next_time.replace(tzinfo=timezone.utc)

    # Generate deterministic event ID
    event_id = f"cron:{user_id}:{thread_id}:{next_time.isoformat().replace('+00:00', 'Z')}"

    return next_time, event_id


def cron_workflow_id(schedule_id: str) -> str:
    """Generate workflow ID for a cron schedule."""
    return f"cron:{schedule_id}"


def validate_schedule_id(schedule_id: str) -> tuple[str, str]:
    """
    Validate and parse a schedule ID.

    Args:
        schedule_id: Schedule ID in format "cron:{user}:{thread}:{part1}:{part2}"

    Returns:
        Tuple of (user_id, thread_id)

    Raises:
        ValueError: If schedule ID is invalid
    """
    if not schedule_id or not schedule_id.startswith("cron:"):
        raise ValueError("invalid schedule ID")

    parts = schedule_id.split(":")
    if len(parts) != 5:  # cron:user:thread:uuid_hex_part1:uuid_hex_part2:
        raise ValueError("invalid schedule ID")

    user_id = parts[1]
    thread_id = parts[2]

    if not user_id or not thread_id:
        raise ValueError("invalid schedule ID")

    return user_id, thread_id


async def ensure_thread_workflow(client: Client, user_id: str, thread_id: str, task_queue: str) -> None:
    """
    Ensure the AgentThreadWorkflow exists for a thread, starting it with None if needed.

    Args:
        client: Temporal client
        user_id: User ID
        thread_id: Thread ID
        task_queue: Task queue name
    """
    workflow_id = thread_workflow_id(user_id, thread_id)
    try:
        await client.start_workflow(
            AgentThreadWorkflow.run,
            None,
            id=workflow_id,
            task_queue=task_queue,
        )
    except WorkflowAlreadyStartedError:
        # Workflow already exists, nothing to do
        pass


@workflow.defn
class CronWorkflow:
    """
    Cron workflow that signals an AgentThreadWorkflow on a schedule.

    Each occurrence is first committed to the inbox with deterministic source + source_event_id,
    then dispatched via the Temporal dispatch path. Duplicate occurrence publication does not
    dispatch again. If no inbox is configured, falls back to direct signal for legacy behavior.
    """

    @workflow.run
    async def run(self, schedule_event: dict) -> None:
        """
        Run the cron workflow.

        Args:
            schedule_event: Schedule configuration containing:
                - cron: Cron expression
                - user_id: Target user ID
                - thread_id: Target thread ID
                - payload: Request payload with "request" field
                - schedule_id: Unique schedule ID
                - engine: (optional) Thread engine value
                - workspace: (optional) Thread workspace ID
                - model: (optional) Thread model
        """
        cron_expression = schedule_event["cron"]
        user_id = schedule_event["user_id"]
        thread_id = schedule_event["thread_id"]
        base_payload = schedule_event["payload"]
        schedule_id = schedule_event["schedule_id"]
        engine = schedule_event.get("engine", "claude_code")
        workspace = schedule_event.get("workspace", "default")
        model = schedule_event.get("model")

        # Get the target workflow handle (for legacy fallback)
        target_workflow_id = thread_workflow_id(user_id, thread_id)
        target_handle = workflow.get_external_workflow_handle(target_workflow_id)

        while True:
            # Calculate next occurrence using workflow time (deterministic)
            now = workflow.now()
            next_time, event_id = next_cron_time(cron_expression, now, user_id, thread_id)

            # Sleep until next time (can be 0 if catching up)
            sleep_seconds = max(0, (next_time - now).total_seconds())
            if sleep_seconds > 0:
                await workflow.sleep(sleep_seconds)

            # Generate deterministic run_id based on occurrence time
            occurrence_time_str = next_time.isoformat().replace('+00:00', 'Z').replace(':', '-').replace('T', '-')
            run_id = f"{schedule_id}:{occurrence_time_str}"

            # Build fresh event for this occurrence with normalized request
            prompt = base_payload["request"] if isinstance(base_payload, dict) and "request" in base_payload else base_payload

            # Use prompt string to create normalized RunAgentInput shape
            normalized_request = normalize_to_run_agent_input(
                prompt=prompt if isinstance(prompt, str) else "",
                thread_id=thread_id,
                run_id=run_id,
                engine=engine,
                workspace=workspace,
                model=model
            )
            request_hash = generate_server_request_hash(normalized_request)

            # Create the payload envelope - same format as AG-UI, followups, webhooks
            payload_envelope = {
                "request": normalized_request,
                "request_hash": request_hash
            }

            # Create the cron event to publish
            cron_event = {
                "event_id": event_id,
                "source_event_id": event_id,
                "event_type": "cron",
                "user_id": user_id,
                "thread_id": thread_id,
                "run_id": run_id,
                "source": "cron",
                "payload": payload_envelope,
                "request_hash": request_hash,
            }

            # First commit to inbox via activity - ensures idempotency
            publish_result = await workflow.execute_activity(
                publish_cron_event,
                cron_event,
                start_to_close_timeout=timedelta(seconds=30),
            )

            # Only process if it wasn't a duplicate
            if not publish_result.get("duplicate", False):
                inbox_event = publish_result.get("inbox_event")
                if inbox_event is not None:
                    # Production path: dispatch via activity using the inbox path
                    await workflow.execute_activity(
                        dispatch_cron_event,
                        inbox_event,
                        start_to_close_timeout=timedelta(seconds=30),
                    )
                    workflow.logger.info("Cron occurrence %s dispatched via inbox", event_id)
                else:
                    # Legacy fallback: direct signal when no inbox configured
                    signal_event = {
                        "event_id": publish_result["event_id"],
                        "source_event_id": event_id,
                        "event_type": "cron",
                        "user_id": user_id,
                        "thread_id": thread_id,
                        "run_id": run_id,
                        "source": "cron",
                        "payload": payload_envelope,
                    }
                    await target_handle.signal("submit", signal_event)
                    workflow.logger.info("Cron occurrence %s dispatched via legacy signal", event_id)
            else:
                workflow.logger.info("Cron occurrence %s was duplicate, skipped", event_id)
