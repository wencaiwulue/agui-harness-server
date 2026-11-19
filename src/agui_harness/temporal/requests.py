"""Normalization of scheduled/external prompts to RunAgentInput shape."""
import hashlib
import json
from typing import Any


def normalize_workspace_id(workspace_id: str) -> str:
    """Normalize a workspace ID for use in forwardedProps.workspace.

    For composite production IDs like "alice:default", extracts the name part "default".
    For legacy plain IDs like "default", returns them unchanged.

    Preserves:
    - Tenant isolation (composite IDs are only created internally for tenant isolation)
    - Engine/model constraints

    Returns:
        Normalized workspace name safe for API validation.
    """
    if ":" in workspace_id:
        # Extract the name part from composite ID like "alice:default"
        return workspace_id.split(":", 1)[1]
    # Return legacy plain IDs unchanged
    return workspace_id


def normalize_to_run_agent_input(
    prompt: str,
    thread_id: str,
    run_id: str,
    engine: str,
    workspace: str,
    model: str | None
) -> dict[str, Any]:
    """Normalize a prompt string to the production RunAgentInput dict shape.

    Returns a dict with:
        - threadId
        - runId
        - messages: list with single user message containing the prompt
        - forwardedProps: with engine, workspace, model from thread config only

    Forbidden overrides (user_id, engine, workspace, etc.) from external input are ignored.
    """
    return {
        "threadId": thread_id,
        "runId": run_id,
        "messages": [
            {"role": "user", "content": prompt}
        ],
        "forwardedProps": {
            "workspace": normalize_workspace_id(workspace),
            "engine": engine,
            "model": model
        }
    }


def generate_server_request_hash(request: dict[str, Any]) -> str:
    """Generate a deterministic hash for a normalized request.

    Used for followups and schedules where we don't have a client-provided hash.
    """
    return hashlib.sha256(
        json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def build_payload_envelope(
    request: dict[str, Any],
    request_hash: str,
    run_at: str | None = None
) -> dict[str, Any]:
    """Build the standard payload envelope for Temporal events.

    All events (agui, followup, webhook, cron) use the same payload shape:
    {
        "request": <normalized request dict>,
        "request_hash": <hash string>,
        "run_at": <optional ISO string for delayed events>
    }
    """
    envelope = {
        "request": request,
        "request_hash": request_hash
    }
    if run_at is not None:
        envelope["run_at"] = run_at
    return envelope


def compute_raw_request_hash(raw_request: dict[str, Any]) -> str:
    """Compute hash from raw request dict (client-provided for AG-UI)."""
    return hashlib.sha256(
        json.dumps(raw_request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
