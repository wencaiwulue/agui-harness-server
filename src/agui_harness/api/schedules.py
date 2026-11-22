import secrets
from datetime import UTC, datetime

from fastapi import APIRouter, Request
from temporalio.exceptions import WorkflowAlreadyStartedError

from agui_harness.api.auth import current_user
from agui_harness.errors import HarnessError
from agui_harness.temporal.cron import (
    CronWorkflow,
    cron_workflow_id,
    ensure_thread_workflow,
    next_cron_time,
    validate_schedule_id,
)
from agui_harness.temporal.requests import normalize_workspace_id

router = APIRouter()


def _generate_schedule_id(user_id: str, thread_id: str) -> str:
    """Generate a unique schedule ID."""
    random_part = secrets.token_hex(16)  # 32 hex characters
    # Split into two parts to keep the 5-part format: cron:user:thread:part1:part2
    part1 = random_part[:16]
    part2 = random_part[16:]
    return f"cron:{user_id}:{thread_id}:{part1}:{part2}"


def _validate_no_overrides(body: dict):
    """Validate that the body doesn't contain forbidden overrides."""
    forbidden_fields = ["user", "engine", "workspace", "cwd", "network", "sandbox"]
    for field in forbidden_fields:
        if field in body:
            raise HarnessError(
                "INVALID_SCHEDULE",
                f"{field} override is not allowed",
                400
            )


@router.post("/v1/schedules", status_code=202)
async def create_schedule(body: dict, request: Request):
    """
    Create a new cron schedule.

    Args:
        body: Must contain:
            - thread_id: Target thread ID
            - cron: Cron expression (UTC)
            - prompt: Prompt to execute on schedule
        Optional:
            - model: Model to use (subject to server-side validation)
    """
    user_id = current_user(request)

    # Validate required fields
    if "thread_id" not in body:
        raise HarnessError("INVALID_SCHEDULE", "thread_id is required", 400)
    if "cron" not in body:
        raise HarnessError("INVALID_SCHEDULE", "cron is required", 400)
    if "prompt" not in body:
        raise HarnessError("INVALID_SCHEDULE", "prompt is required", 400)

    thread_id = body["thread_id"]
    cron_expression = body["cron"]
    prompt = body["prompt"]

    # Validate no forbidden overrides
    _validate_no_overrides(body)

    # Validate thread exists and user owns it
    thread = await request.app.state.runs.store.get_thread(thread_id)
    if thread is None or thread.user_id != user_id:
        raise HarnessError("NOT_FOUND", "thread not found", 404)

    # Validate cron expression
    try:
        # Just validate, we don't need the result yet
        next_cron_time(cron_expression, datetime.now(UTC), user_id, thread_id)
    except ValueError as e:
        if "invalid cron expression" in str(e):
            raise HarnessError("INVALID_SCHEDULE", "invalid cron expression", 400)
        raise HarnessError("INVALID_SCHEDULE", str(e), 400)

    # Generate schedule ID
    schedule_id = _generate_schedule_id(user_id, thread_id)

    # Ensure the thread workflow exists before starting cron
    try:
        await ensure_thread_workflow(
            request.app.state.temporal_client,
            user_id,
            thread_id,
            request.app.state.settings.temporal_task_queue
        )
    except Exception:  # noqa: BLE001
        # Don't leak internal errors
        raise HarnessError("TEMPORAL_UNAVAILABLE", "scheduling temporarily unavailable", 503)

    # Build the schedule event with thread config for normalization
    schedule_event = {
        "schedule_id": schedule_id,
        "cron": cron_expression,
        "user_id": user_id,
        "thread_id": thread_id,
        "engine": thread.engine.value,
        "workspace": normalize_workspace_id(thread.workspace_id),
        "model": thread.model,
        "payload": {
            "request": prompt,
        },
    }

    # Start the cron workflow
    try:
        await request.app.state.temporal_client.start_workflow(
            CronWorkflow.run,
            schedule_event,
            id=cron_workflow_id(schedule_id),
            task_queue=request.app.state.settings.temporal_task_queue,
        )
    except WorkflowAlreadyStartedError:
        # This shouldn't happen with cryptographically random IDs, but handle it
        raise HarnessError("TEMPORAL_UNAVAILABLE", "scheduling temporarily unavailable", 503)
    except Exception:  # noqa: BLE001
        # Don't leak internal errors
        raise HarnessError("TEMPORAL_UNAVAILABLE", "scheduling temporarily unavailable", 503)

    return {"schedule_id": schedule_id}


@router.delete("/v1/schedules/{schedule_id}")
async def delete_schedule(schedule_id: str, request: Request):
    """
    Delete a cron schedule.

    This cancels future triggers but doesn't withdraw already-signaled events.
    """
    user_id = current_user(request)

    # Validate schedule ID format and ownership
    try:
        schedule_user_id, _ = validate_schedule_id(schedule_id)
    except ValueError:
        raise HarnessError("NOT_FOUND", "schedule not found", 404)

    # Verify ownership
    if schedule_user_id != user_id:
        # Return 404 not 403 to avoid leaking existence
        raise HarnessError("NOT_FOUND", "schedule not found", 404)

    # Cancel the workflow
    try:
        handle = request.app.state.temporal_client.get_workflow_handle(
            cron_workflow_id(schedule_id)
        )
        await handle.cancel()
    except Exception:  # noqa: BLE001,S110
        # Don't leak internal errors, including if workflow not found
        pass

    return {"cancelled": True}
