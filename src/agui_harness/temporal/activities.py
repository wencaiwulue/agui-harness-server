from temporalio import activity
from temporalio.exceptions import ApplicationError
from agui_harness.temporal.services import get_services


@activity.defn
async def execute_turn(event: dict) -> str:
    services = get_services()
    if event["event_type"] in {"prompt", "followup", "cron", "webhook"}:
        run = await services.runs.start_prompt(
            event["user_id"],
            event["payload"]["request"],
            event["payload"]["request_hash"],
        )
    elif event["event_type"] == "resume":
        run = await services.approvals.start_resume(
            event["user_id"],
            event["payload"]["request"],
            event["payload"]["request_hash"],
        )
    else:
        # Unsupported event type - non-retryable failure
        raise ApplicationError(
            f"unsupported event type: {event['event_type']}",
            type="InvalidEventType",
            non_retryable=True,
        )
    return run.status.value
