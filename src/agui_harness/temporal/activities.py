from temporalio import activity
from agui_harness.temporal.services import get_services
from agui_harness.domain import RunStatus


@activity.defn
async def execute_turn(event: dict) -> str:
    services = get_services()
    try:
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
            raise ValueError(f"unsupported event type: {event['event_type']}")
        return run.status.value
    except Exception:
        # Return FAILED for any error - let existing services handle validation
        return RunStatus.FAILED.value
