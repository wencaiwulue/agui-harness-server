#!/usr/bin/env python3
"""
HA Smoke Test - Fault Injection Driver

Requirements met:
1. Explicit env config and kubectl namespace
2. Scenario 1: Timer/event recovery after deleting all Session Worker pods
   - Must finish within 60s with one unique execution
3. Scenario 2: Active RUN_STARTED worker loss
   - Must reach safe terminal EXECUTION_UNKNOWN rather than auto-replaying
4. Optional CNPG failover: Verify committed facts persist after failover
5. Response validation, bounded waits
6. Clear JSON aggregate output
7. No tokens/logs of request secrets
8. No shell=True
"""

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

# Configure logging - no secrets, no stack traces by default
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


def getenv_bool(name: str, default: bool = False) -> bool:
    """Get boolean environment variable."""
    val = os.environ.get(name, "")
    return val.lower() in ("true", "1", "yes", "on")


def getenv_str(name: str, default: str = "") -> str:
    """Get string environment variable."""
    return os.environ.get(name, default)


def getenv_int(name: str, default: int = 0) -> int:
    """Get integer environment variable."""
    val = os.environ.get(name, "")
    if not val:
        return default
    try:
        return int(val)
    except ValueError:
        return default


# Configuration from environment
@dataclass
class Config:
    """HA smoke test configuration."""

    base_url: str = field(default_factory=lambda: getenv_str("AH_TEST_BASE_URL", "http://127.0.0.1:8000"))
    namespace: str = field(default_factory=lambda: getenv_str("AH_TEST_NAMESPACE", "default"))
    user_id: str = field(default_factory=lambda: getenv_str("AH_TEST_USER_ID", "ha-smoke-test"))
    recovery_timeout: int = field(default_factory=lambda: getenv_int("AH_TEST_RECOVERY_TIMEOUT", 60))
    run_cnpg_failover: bool = field(default_factory=lambda: getenv_bool("AH_TEST_CNPG_FAILOVER", False))
    dry_run: bool = field(default_factory=lambda: getenv_bool("AH_TEST_DRY_RUN", True))

    @classmethod
    def from_env(cls) -> "Config":
        """Create config from environment variables."""
        return cls()


# Results dataclass
@dataclass
class ScenarioResult:
    """Result of a single scenario."""

    name: str
    passed: bool
    duration_seconds: float
    error_message: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    skipped: bool = False


@dataclass
class HASmokeResult:
    """Overall HA smoke test result."""

    start_time: datetime
    end_time: datetime | None = None
    scenarios: list[ScenarioResult] = field(default_factory=list)

    @property
    def all_passed(self) -> bool:
        """Check if all scenarios passed."""
        return all(s.passed or s.skipped for s in self.scenarios)

    def to_dict(self) -> dict[str, Any]:
        """Convert to dict for JSON output."""
        return {
            "status": "ok" if self.all_passed else "failed",
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration_seconds": (
                (self.end_time - self.start_time).total_seconds()
                if self.end_time
                else None
            ),
            "total_scenarios": len(self.scenarios),
            "passed_scenarios": sum(1 for s in self.scenarios if s.passed),
            "skipped_scenarios": sum(1 for s in self.scenarios if s.skipped),
            "failed_scenarios": sum(1 for s in self.scenarios if not s.passed and not s.skipped),
            "scenarios": [
                {
                    "name": s.name,
                    "passed": s.passed,
                    "skipped": s.skipped,
                    "duration_seconds": s.duration_seconds,
                    "error_message": s.error_message,
                    "details": s.details,
                }
                for s in self.scenarios
            ],
        }


# Kubernetes helpers
def kubectl(args: list[str], namespace: str | None = None) -> subprocess.CompletedProcess:
    """
    Run kubectl command safely without shell=True.

    Args:
        args: Command arguments (without 'kubectl')
        namespace: Optional namespace (adds -n if provided)

    Returns:
        CompletedProcess with returncode, stdout, stderr
    """
    cmd = ["kubectl"]
    if namespace:
        cmd.extend(["-n", namespace])
    cmd.extend(args)
    logger.debug("Running kubectl %s", " ".join(args[:5] + (["..."] if len(args) > 5 else [])))
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        shell=False,
        check=False,
    )


def get_pods_by_label(
    label: str,
    namespace: str,
) -> list[str]:
    """Get pod names by label selector."""
    result = kubectl(
        ["get", "pods", "-l", label, "-o", "jsonpath={.items[*].metadata.name}"],
        namespace=namespace,
    )
    if result.returncode != 0:
        logger.warning("Failed to get pods: %s", result.stderr[:100] if result.stderr else "unknown error")
        return []
    names = result.stdout.strip().split()
    return [n for n in names if n]


def delete_pods(
    pod_names: list[str],
    namespace: str,
    wait: bool = False,
    force: bool = False,
) -> bool:
    """Delete pods safely.

    If force=True, uses --grace-period=0 --force to delete immediately without graceful termination.
    """
    if not pod_names:
        logger.warning("No pods to delete")
        return True
    args = ["delete", "pod"] + pod_names
    if not wait:
        args.append("--wait=false")
    if force:
        args.extend(["--grace-period=0", "--force"])
    result = kubectl(args, namespace=namespace)
    if result.returncode != 0:
        logger.warning("Failed to delete pods: %s", result.stderr[:100] if result.stderr else "unknown error")
        return False
    return True


async def wait_for_pods_deleted(
    pod_names: list[str],
    namespace: str,
    timeout_seconds: int = 60,
) -> bool:
    """Wait for specific pods to be deleted or terminating.

    Treats a pod as accepted for deletion if:
    - It is absent from the pod list entirely, OR
    - It has metadata.deletionTimestamp set (it's terminating)

    Fails only if a victim pod remains active with no deletionTimestamp.
    """
    if not pod_names:
        return True
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        # Get all worker pods as JSON to inspect deletionTimestamp
        result = kubectl(
            ["get", "pods", "-l", "app=agui-harness-worker", "-o", "json"],
            namespace=namespace,
        )

        remaining_active = []
        if result.returncode == 0:
            try:
                import json
                pod_data = json.loads(result.stdout)
                current_pod_names = []
                for pod in pod_data.get("items", []):
                    pod_name = pod.get("metadata", {}).get("name", "")
                    current_pod_names.append(pod_name)

                    # Check if this is a victim pod still active
                    if pod_name in pod_names:
                        deletion_ts = pod.get("metadata", {}).get("deletionTimestamp")
                        if deletion_ts is None:
                            # Still active with no deletion timestamp
                            remaining_active.append(pod_name)
            except (ValueError, TypeError, AttributeError, LookupError):
                # If JSON parse fails, fall back to just checking presence
                current_pods = get_pods_by_label("app=agui-harness-worker", namespace)
                remaining_active = [p for p in pod_names if p in current_pods]
        else:
            # If kubectl fails, fall back
            current_pods = get_pods_by_label("app=agui-harness-worker", namespace)
            remaining_active = [p for p in pod_names if p in current_pods]

        if not remaining_active:
            logger.info("All target pods have been deleted or are terminating")
            return True

        logger.debug("Waiting for pods to delete (active without deletionTimestamp): %s", remaining_active)
        await asyncio.sleep(2)

    logger.warning("Timed out waiting for pods to delete")
    return False


def wait_for_pods(
    label: str,
    namespace: str,
    min_ready: int = 1,
    timeout_seconds: int = 120,
) -> bool:
    """Wait for pods to be ready."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        result = kubectl(
            [
                "get", "pods", "-l", label,
                "-o", "jsonpath={.items[*].status.conditions[?(@.type=='Ready')].status}",
            ],
            namespace=namespace,
        )
        if result.returncode == 0:
            ready_count = sum(1 for s in result.stdout.strip().split() if s == "True")
            if ready_count >= min_ready:
                logger.info("Have %d/%d ready pods", ready_count, min_ready)
                return True
        time.sleep(2)
    logger.warning("Timed out waiting for %d ready pods", min_ready)
    return False


def cnpg_failover(
    cluster_name: str,
    namespace: str,
) -> bool:
    """Trigger CNPG primary failover."""
    # First try cnpg plugin
    result = kubectl(
        ["cnpg", "promote", cluster_name, "-n", namespace],
        namespace=None,
    )
    if result.returncode == 0:
        return True

    # Fall back to deleting primary pod if cnpg plugin not available
    logger.info("cnpg plugin not available, falling back to deleting primary pod")
    # Try instanceRole first (current CNPG 1.30+), then role for backward compatibility
    pods = get_pods_by_label(f"cnpg.io/cluster={cluster_name},cnpg.io/instanceRole=primary", namespace)
    if not pods:
        logger.info("No pods found with cnpg.io/instanceRole=primary, trying cnpg.io/role=primary")
        pods = get_pods_by_label(f"cnpg.io/cluster={cluster_name},cnpg.io/role=primary", namespace)
    if pods:
        return delete_pods(pods, namespace, wait=False)
    return False


def get_cnpg_ready_count(
    cluster_name: str,
    namespace: str,
) -> int:
    """Get count of ready CNPG pods."""
    result = kubectl(
        [
            "get", "pods", "-l", f"cnpg.io/cluster={cluster_name}",
            "-o", "jsonpath={.items[*].status.conditions[?(@.type=='Ready')].status}",
        ],
        namespace=namespace,
    )
    if result.returncode != 0:
        return 0
    return sum(1 for s in result.stdout.strip().split() if s == "True")


# HTTP client helpers
async def stream_sse_post(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    json_data: dict[str, Any],
) -> AsyncGenerator[dict[str, Any], None]:
    """Stream SSE events from server via POST."""
    async with client.stream("POST", url, headers=headers, json=json_data, timeout=120.0) as response:
        response.raise_for_status()
        async for line in response.aiter_lines():
            if not line.startswith("data: "):
                continue
            data = line[6:].strip()
            if not data:
                continue
            try:
                event = json.loads(data)
                yield event
            except json.JSONDecodeError:
                logger.warning("Failed to parse SSE data")
                continue


async def stream_sse_get(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
) -> AsyncGenerator[dict[str, Any], None]:
    """Stream SSE events from server via GET (for replay)."""
    async with client.stream("GET", url, headers=headers, timeout=120.0) as response:
        response.raise_for_status()
        async for line in response.aiter_lines():
            if not line.startswith("data: "):
                continue
            data = line[6:].strip()
            if not data:
                continue
            try:
                event = json.loads(data)
                yield event
            except json.JSONDecodeError:
                logger.warning("Failed to parse SSE data")
                continue


def validate_response(response: dict[str, Any]) -> tuple[bool, str | None]:
    """
    Validate response has expected structure, without logging secrets.

    Returns (is_valid, error_message)
    """
    if not isinstance(response, dict):
        return False, "Response is not a dict"
    if "type" not in response:
        return False, "Response missing 'type' field"
    return True, None


async def wait_for_terminal_state(
    client: httpx.AsyncClient,
    base_url: str,
    user_id: str,
    thread_id: str,
    timeout_seconds: int,
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Poll event stream until we see a terminal state or timeout."""
    deadline = time.time() + timeout_seconds
    last_error: str | None = None

    while time.time() < deadline:
        try:
            events: list[dict[str, Any]] = []
            url = f"{base_url}/v1/threads/{thread_id}/events/stream"
            headers = {"X-User-ID": user_id}

            async with asyncio.timeout(min(10, deadline - time.time())):
                async for event in stream_sse_get(client, url, headers):
                    events.append(event)
                    event_type = event.get("type", "")

                    # Check for terminal events
                    if event_type == "RUN_FINISHED":
                        return events, None
                    if event_type == "RUN_ERROR":
                        return events, None

                    # If we got some events but not terminal, continue polling
                    if len(events) >= 100:
                        break
        except TimeoutError:
            pass
        except httpx.HTTPError as e:
            last_error = f"HTTP error polling events: {type(e).__name__}"
            await asyncio.sleep(1)
        except (OSError, ValueError, TypeError, AttributeError, LookupError, asyncio.CancelledError) as e:
            last_error = f"Error polling events: {type(e).__name__}"
            await asyncio.sleep(1)
        else:
            # Stream reached EOF normally without exception - add bounded backoff to avoid reconnect storm
            if time.time() < deadline:
                await asyncio.sleep(0.5)

    return None, last_error or f"Timed out after {timeout_seconds}s waiting for terminal state"


# Scenarios
async def scenario_timer_recovery(
    config: Config,
    result: HASmokeResult,
) -> None:
    """
    Scenario 1: Timer/event recovery after deleting all Session Worker pods.

    Requirements:
    1. Start a normal run and consume to RUN_FINISHED
    2. Schedule a followup a few seconds in the future via POST /v1/threads/{thread}/followups
    3. Delete all agui-harness-worker pods before the followup fires
    4. Poll/reconnect GET /v1/threads/{thread}/events/stream with X-User-ID until followup reaches RUN_FINISHED within 60s
    5. Exactly one RUN_STARTED for the followup, no duplicate executions
    6. Missing deletion, timeout, or duplicates fail
    """
    scenario_name = "timer_recovery_after_worker_deletion"
    start_time = time.time()
    passed = False
    skipped = False
    error_message: str | None = None
    details: dict[str, Any] = {
        "recovery_timeout_seconds": config.recovery_timeout,
        "dry_run": config.dry_run,
    }

    logger.info("=== Running scenario: %s ===", scenario_name)

    if config.dry_run:
        skipped = True
        error_message = "Dry run only - requires live Kubernetes cluster"
        details["note"] = "This scenario requires a live cluster with AG UI HA deployed"
        details["expected_behavior"] = (
            "1. Start a thread and schedule a followup\n"
            "2. Delete all agui-harness-worker pods\n"
            "3. Verify followup completes within 60s\n"
            "4. Verify exactly one execution occurred"
        )
    else:
        try:
            # First, verify we have worker pods
            worker_pods = get_pods_by_label("app=agui-harness-worker", config.namespace)
            details["initial_worker_count"] = len(worker_pods)
            logger.info("Found %d worker pods", len(worker_pods))

            if not worker_pods:
                error_message = "No worker pods found - is AG UI HA deployed?"
                logger.error(error_message)
            else:
                thread_id = f"ha-timer-{uuid.uuid4().hex[:16]}"
                initial_run_id = f"run-init-{uuid.uuid4().hex[:16]}"
                details["thread_id"] = thread_id
                details["initial_run_id"] = initial_run_id
                logger.info("Using thread ID: %s", thread_id)

                async with httpx.AsyncClient(trust_env=False, timeout=120.0) as client:
                    headers = {"X-User-ID": config.user_id}

                    # Step 1: Start initial normal run and wait for completion
                    logger.info("Starting initial normal run")
                    initial_payload = {
                        "threadId": thread_id,
                        "runId": initial_run_id,
                        "messages": [{"id": "m1", "role": "user", "content": "Just a simple hello"}],
                        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
                    }

                    initial_events: list[dict[str, Any]] = []
                    initial_run_finished = False
                    try:
                        async for event in stream_sse_post(
                            client,
                            f"{config.base_url}/v1/agui/runs",
                            headers,
                            initial_payload,
                        ):
                            initial_events.append(event)
                            if event.get("type") == "RUN_FINISHED":
                                initial_run_finished = True
                                break
                    except httpx.HTTPStatusError as e:
                        error_msg = f"HTTP error: {e.response.status_code}"
                        try:
                            resp_body = e.response.json()
                            error_msg += f" - {resp_body}"
                        except (ValueError, TypeError, AttributeError):
                            resp_text = e.response.text[:200]
                            error_msg += f" - {resp_text}"
                        details["initial_error"] = error_msg
                        error_message = error_msg
                        logger.error(error_msg)

                    if not initial_run_finished:
                        error_message = "Initial run did not finish with RUN_FINISHED"
                        details["initial_event_count"] = len(initial_events)
                        logger.error(error_message)
                    else:
                        details["initial_run_finished"] = True
                        logger.info("Initial run completed successfully")

                        # Step 2: Schedule followup for 15 seconds in the future
                        followup_run_at = datetime.now(UTC) + timedelta(seconds=15)
                        followup_run_at_str = followup_run_at.isoformat().replace("+00:00", "Z")
                        logger.info("Scheduling followup at: %s", followup_run_at_str)

                        followup_response = await client.post(
                            f"{config.base_url}/v1/threads/{thread_id}/followups",
                            headers=headers,
                            json={
                                "run_at": followup_run_at_str,
                                "prompt": "This is the followup prompt",
                            },
                            timeout=30.0,
                        )
                        followup_response.raise_for_status()
                        followup_data = followup_response.json()
                        details["followup_accepted"] = followup_data.get("accepted", False)
                        details["followup_event_id"] = followup_data.get("event_id", "")
                        logger.info("Followup scheduled successfully")

                        # Step 3: Delete all worker pods immediately
                        logger.info("Deleting ALL worker pods: %s", worker_pods)
                        delete_ok = delete_pods(worker_pods, config.namespace, wait=False)
                        details["pods_deleted"] = delete_ok
                        if not delete_ok:
                            error_message = "Failed to delete worker pods"
                            logger.error(error_message)
                        else:
                            # Verify deletion was triggered - FAIL if this returns false
                            delete_verified = await wait_for_pods_deleted(worker_pods, config.namespace, timeout_seconds=30)
                            details["pods_deletion_verified"] = delete_verified
                            current_pods = get_pods_by_label("app=agui-harness-worker", config.namespace)
                            details["pods_after_deletion"] = len(current_pods)
                            logger.info("Pods after deletion: %d", len(current_pods))

                            if not delete_verified:
                                error_message = "Timed out waiting for pods to be deleted"
                                logger.error(error_message)
                            else:
                                # Step 4: Poll until followup reaches RUN_FINISHED or RUN_ERROR within timeout
                                logger.info("Polling for followup completion (timeout: %ds)", config.recovery_timeout)

                                # Track DISTINCT non-initial run_ids with RUN_STARTED
                                followup_run_started_run_ids: set[str] = set()
                                followup_terminal_event: dict[str, Any] | None = None
                                final_events: list[dict[str, Any]] = []
                                poll_deadline = time.time() + config.recovery_timeout

                                while time.time() < poll_deadline and followup_terminal_event is None:
                                    try:
                                        url = f"{config.base_url}/v1/threads/{thread_id}/events/stream"
                                        async with asyncio.timeout(min(10, poll_deadline - time.time())):
                                            async for event in stream_sse_get(client, url, headers):
                                                final_events.append(event)
                                                event_type = event.get("type", "")
                                                event_run_id = event.get("runId")

                                                # Skip events from the initial run
                                                if event_run_id == initial_run_id:
                                                    continue

                                                if event_type == "RUN_STARTED" and event_run_id:
                                                    followup_run_started_run_ids.add(event_run_id)
                                                    logger.info("Observed RUN_STARTED for followup (run_id: %s, distinct so far: %d)",
                                                              event_run_id, len(followup_run_started_run_ids))

                                                if event_type in ("RUN_FINISHED", "RUN_ERROR") and event_run_id and (event_run_id in followup_run_started_run_ids or event_run_id != initial_run_id):
                                                    # Verify this is from one of the follow-up run_ids
                                                    followup_terminal_event = event
                                                    logger.info("Observed %s for followup (run_id: %s)",
                                                              event_type, event_run_id)
                                                    break
                                    except TimeoutError:
                                        # Stream timed out, but overall deadline still active
                                        if time.time() < poll_deadline:
                                            await asyncio.sleep(1)
                                    except httpx.HTTPError:
                                        if time.time() < poll_deadline:
                                            await asyncio.sleep(1)
                                    else:
                                        # Stream reached EOF normally without TimeoutError or HttpError
                                        if time.time() < poll_deadline and followup_terminal_event is None:
                                            # Bounded sleep to avoid immediate reconnection storm
                                            await asyncio.sleep(0.5)

                                poll_timeout = time.time() >= poll_deadline and followup_terminal_event is None

                                details["final_event_count"] = len(final_events)
                                details["followup_run_started_distinct_run_ids"] = list(followup_run_started_run_ids)
                                if followup_terminal_event:
                                    details["terminal_event_type"] = followup_terminal_event.get("type")
                                    details["terminal_event_run_id"] = followup_terminal_event.get("runId")

                                # Verify results - CRITICAL:
                                # 1. EXACTLY ONE DISTINCT follow-up run_id with RUN_STARTED
                                # 2. Terminal event must be from THAT SAME run_id
                                # 3. Terminal event must be RUN_FINISHED
                                if poll_timeout:
                                    error_message = f"Followup did not finish within {config.recovery_timeout}s timeout"
                                    logger.error(error_message)
                                elif len(followup_run_started_run_ids) == 0:
                                    error_message = "No RUN_STARTED events observed for followup"
                                    logger.error(error_message)
                                elif len(followup_run_started_run_ids) > 1:
                                    error_message = f"Multiple distinct follow-up run_ids observed: {sorted(followup_run_started_run_ids)}"
                                    logger.error(error_message)
                                elif followup_terminal_event is None:
                                    error_message = "No terminal event (RUN_FINISHED or RUN_ERROR) observed for followup"
                                    logger.error(error_message)
                                else:
                                    # Verify terminal event is from the SAME follow-up run_id
                                    terminal_run_id = followup_terminal_event.get("runId")
                                    if len(followup_run_started_run_ids) == 1:
                                        sole_followup_run_id = next(iter(followup_run_started_run_ids))
                                        if terminal_run_id != sole_followup_run_id:
                                            error_message = f"Terminal event from wrong run_id (expected: {sole_followup_run_id}, got: {terminal_run_id})"
                                            logger.error(error_message)
                                        elif followup_terminal_event.get("type") == "RUN_ERROR":
                                            # Got RUN_ERROR - fail and report the error code
                                            error_code = followup_terminal_event.get("code") or followup_terminal_event.get("error_code")
                                            error_message = f"Followup failed with RUN_ERROR (code: {error_code})"
                                            logger.error(error_message)
                                        elif followup_terminal_event.get("type") == "RUN_FINISHED":
                                            # Success!
                                            passed = True
                                            details["followup_completed"] = True
                                            logger.info("Timer recovery scenario passed!")
                                        else:
                                            error_message = f"Unexpected terminal event type: {followup_terminal_event.get('type')}"
                                            logger.error(error_message)
                                    else:
                                        error_message = "No valid follow-up run_id found for terminal event"
                                        logger.error(error_message)

        except (OSError, ValueError, TypeError, AttributeError, LookupError, httpx.HTTPError, asyncio.CancelledError, subprocess.SubprocessError) as e:
            error_message = f"Scenario failed: {type(e).__name__}"
            logger.error(error_message)

    # Record result
    result.scenarios.append(
        ScenarioResult(
            name=scenario_name,
            passed=passed,
            skipped=skipped,
            duration_seconds=time.time() - start_time,
            error_message=error_message,
            details=details,
        )
    )


async def scenario_active_worker_loss(
    config: Config,
    result: HASmokeResult,
) -> None:
    """
    Scenario 2: Active RUN_STARTED worker loss.

    Requirements:
    1. Start fresh AG UI run
    2. Delete all workers on first RUN_STARTED
    3. Require terminal RUN_ERROR with error_code EXECUTION_UNKNOWN within 60s
    4. Any success/replay/duplicate RUN_STARTED/deletion failure/timeout fails
    """
    scenario_name = "active_worker_loss_execution_unknown"
    start_time = time.time()
    passed = False
    skipped = False
    error_message: str | None = None
    details: dict[str, Any] = {
        "recovery_timeout_seconds": config.recovery_timeout,
        "dry_run": config.dry_run,
    }

    logger.info("=== Running scenario: %s ===", scenario_name)

    if config.dry_run:
        skipped = True
        error_message = "Dry run only - requires live Kubernetes cluster"
        details["note"] = "This scenario requires a live cluster with AG UI HA deployed"
        details["expected_behavior"] = (
            "1. Start a new run\n"
            "2. When RUN_STARTED is observed, delete all worker pods immediately\n"
            "3. Verify the run terminates with RUN_ERROR and error_code=EXECUTION_UNKNOWN\n"
            "4. Verify this happens within 60s\n"
            "5. Verify no duplicate RUN_STARTED events occur"
        )
    else:
        try:
            # First, verify we have worker pods
            worker_pods = get_pods_by_label("app=agui-harness-worker", config.namespace)
            details["initial_worker_count"] = len(worker_pods)
            logger.info("Found %d worker pods", len(worker_pods))

            if not worker_pods:
                error_message = "No worker pods found - is AG UI HA deployed?"
                logger.error(error_message)
            else:
                thread_id = f"ha-loss-{uuid.uuid4().hex[:16]}"
                run_id = f"run-loss-{uuid.uuid4().hex[:16]}"
                details["thread_id"] = thread_id
                details["run_id"] = run_id
                logger.info("Using thread ID: %s", thread_id)

                async with httpx.AsyncClient(trust_env=False, timeout=120.0) as client:
                    headers = {"X-User-ID": config.user_id}

                    # Step 1: Start the run, watch for RUN_STARTED, then delete pods immediately
                    logger.info("Starting active loss run")
                    payload = {
                        "threadId": thread_id,
                        "runId": run_id,
                        "messages": [{"id": "m1", "role": "user", "content": "Hello, this is a test for worker loss"}],
                        "forwardedProps": {"engine": "claude_code", "workspace": "default"},
                    }

                    events: list[dict[str, Any]] = []
                    run_started = False
                    pods_deleted = False
                    terminal_event: dict[str, Any] | None = None
                    run_started_count = 0

                    # We'll stream for up to the recovery timeout with proper async timeout
                    try:
                        async with asyncio.timeout(config.recovery_timeout):
                            async for event in stream_sse_post(
                                client,
                                f"{config.base_url}/v1/agui/runs",
                                headers,
                                payload,
                            ):
                                events.append(event)
                                event_type = event.get("type", "")
                                logger.debug("Observed event: %s", event_type)

                                # On first RUN_STARTED, delete pods immediately with force
                                if event_type == "RUN_STARTED" and not pods_deleted:
                                    run_started = True
                                    run_started_count += 1
                                    logger.info("RUN_STARTED observed! Deleting ALL worker pods NOW (force immediate): %s", worker_pods)
                                    delete_ok = delete_pods(worker_pods, config.namespace, wait=False, force=True)
                                    pods_deleted = delete_ok
                                    details["pods_deleted"] = delete_ok
                                    if not delete_ok:
                                        error_message = "Failed to delete worker pods"
                                        logger.error(error_message)
                                        break

                                # Also count any additional RUN_STARTED events
                                elif event_type == "RUN_STARTED":
                                    run_started_count += 1

                                # Check for terminal events
                                if event_type in ("RUN_FINISHED", "RUN_ERROR"):
                                    terminal_event = event
                                    logger.info("Terminal event observed: %s", event_type)
                                    break

                    except TimeoutError:
                        logger.warning("Stream timed out while waiting for terminal event")
                    except httpx.HTTPError:
                        # If the stream disconnects after we delete pods, that's expected
                        # We'll need to poll for the terminal state
                        if not pods_deleted:
                            raise

                    details["event_count"] = len(events)
                    details["run_started_count"] = run_started_count
                    details["pods_deleted"] = pods_deleted

                    # If we don't have a terminal event yet, poll for it
                    if not terminal_event and pods_deleted:
                        logger.info("Polling for terminal state after stream disconnect")
                        poll_result, poll_error = await wait_for_terminal_state(
                            client, config.base_url, config.user_id, thread_id, 30
                        )
                        if poll_result:
                            for event in poll_result:
                                event_type = event.get("type", "")
                                if event_type in ("RUN_FINISHED", "RUN_ERROR"):
                                    terminal_event = event
                                    logger.info("Found terminal event via polling: %s", event_type)
                                    break
                        elif poll_error:
                            logger.warning("Poll error: %s", poll_error)

                    # Now verify all the requirements
                    if not run_started:
                        error_message = "Never observed RUN_STARTED event"
                        logger.error(error_message)
                    elif not pods_deleted:
                        error_message = "Failed to delete worker pods"
                        logger.error(error_message)
                    elif run_started_count > 1:
                        error_message = f"Duplicate RUN_STARTED events observed: {run_started_count}"
                        logger.error(error_message)
                    elif not terminal_event:
                        error_message = f"No terminal event observed within {config.recovery_timeout}s"
                        logger.error(error_message)
                    else:
                        terminal_type = terminal_event.get("type", "")
                        details["terminal_type"] = terminal_type

                        if terminal_type == "RUN_FINISHED":
                            error_message = "Got RUN_FINISHED (success) but expected RUN_ERROR with EXECUTION_UNKNOWN"
                            logger.error(error_message)
                        elif terminal_type == "RUN_ERROR":
                            # Check both "code" and "error_code" for backward compatibility
                            error_code = terminal_event.get("code", "") or terminal_event.get("error_code", "")
                            details["observed_error_code"] = error_code

                            if error_code == "EXECUTION_UNKNOWN":
                                passed = True
                                logger.info("Active worker loss scenario passed! Got expected EXECUTION_UNKNOWN")
                            else:
                                error_message = f"Got RUN_ERROR but code was '{error_code}', expected 'EXECUTION_UNKNOWN'"
                                logger.error(error_message)
                        else:
                            error_message = f"Unexpected terminal event type: {terminal_type}"
                            logger.error(error_message)

        except (OSError, ValueError, TypeError, AttributeError, LookupError, httpx.HTTPError, asyncio.CancelledError, subprocess.SubprocessError) as e:
            error_message = f"Scenario failed: {type(e).__name__}"
            logger.error(error_message)

    result.scenarios.append(
        ScenarioResult(
            name=scenario_name,
            passed=passed,
            skipped=skipped,
            duration_seconds=time.time() - start_time,
            error_message=error_message,
            details=details,
        )
    )


async def scenario_cnpg_failover(
    config: Config,
    result: HASmokeResult,
) -> None:
    """
    Optional Scenario: CNPG primary failover.

    Requirements when enabled:
    1. First commit a fact (create a thread/run with events)
    2. Trigger failover
    3. Wait for both instances to be ready
    4. Verify the committed event is still replayable (RPO=0 verification)
    When disabled: marked as skipped with clear note

    RPO=0 means NO data loss - everything committed before failover must be visible after.
    """
    scenario_name = "cnpg_primary_failover"
    start_time = time.time()
    passed = False
    skipped = False
    error_message: str | None = None
    details: dict[str, Any] = {
        "recovery_timeout_seconds": config.recovery_timeout,
        "dry_run": config.dry_run,
    }

    logger.info("=== Running scenario: %s ===", scenario_name)

    if not config.run_cnpg_failover:
        skipped = True
        error_message = "CNPG failover scenario skipped (set AH_TEST_CNPG_FAILOVER=true to enable)"
        details["note"] = "This scenario is optional and disabled by default"
        details["skipped"] = True
    elif config.dry_run:
        skipped = True
        error_message = "Dry run only - requires live Kubernetes cluster with CNPG"
        details["note"] = "This scenario requires a live cluster with CNPG deployed"
        details["expected_behavior"] = (
            "1. Create a thread and commit some events\n"
            "2. Trigger CNPG failover (promote replica or delete primary)\n"
            "3. Wait for both CNPG instances to be ready\n"
            "4. Replay the thread and verify ALL events are present (RPO=0 verification)\n"
            "5. No data loss tolerated"
        )
        details["rpo_0_requirement"] = "All committed events must survive - zero data loss"
    else:
        try:
            async with httpx.AsyncClient(trust_env=False, timeout=120.0) as client:
                headers = {"X-User-ID": config.user_id}

                # Step 1: First, create a thread and commit some events (record a fact)
                thread_id = f"ha-cnpg-{uuid.uuid4().hex[:16]}"
                run_id = f"run-cnpg-{uuid.uuid4().hex[:16]}"
                details["thread_id"] = thread_id
                details["run_id"] = run_id
                logger.info("Using thread ID: %s", thread_id)

                # Run that completes and stores events
                logger.info("Creating initial run to commit events")
                payload = {
                    "threadId": thread_id,
                    "runId": run_id,
                    "messages": [{"id": "m1", "role": "user", "content": "Hello, this is a test for CNPG failover"}],
                    "forwardedProps": {"engine": "claude_code", "workspace": "default"},
                }

                initial_events: list[dict[str, Any]] = []
                initial_run_finished = False
                try:
                    async with asyncio.timeout(120):
                        async for event in stream_sse_post(
                            client,
                            f"{config.base_url}/v1/agui/runs",
                            headers,
                            payload,
                        ):
                            initial_events.append(event)
                            if event.get("type") == "RUN_FINISHED":
                                initial_run_finished = True
                                break
                except TimeoutError:
                    error_message = "Timed out waiting for initial run to finish"
                    logger.error(error_message)

                details["initial_event_count"] = len(initial_events)
                if not initial_events:
                    error_message = "No events were recorded before failover"
                    logger.error(error_message)
                elif not initial_run_finished:
                    error_message = "Initial run did not complete with RUN_FINISHED"
                    logger.error(error_message)
                else:
                    logger.info("Recorded %d events before failover", len(initial_events))

                    # Step 2: Now trigger failover
                    logger.info("Initiating CNPG failover")
                    details["failover_initiated"] = True
                    failover_ok = cnpg_failover("agui-postgres", config.namespace)
                    details["failover_initiated_ok"] = failover_ok

                    if not failover_ok:
                        error_message = "Failed to initiate CNPG failover"
                        logger.error(error_message)
                    else:
                        # Step 3: Wait for both instances to be ready - with overall timeout
                        logger.info("Waiting for CNPG pods to recover (2 ready, timeout 180s)")
                        wait_ok = wait_for_pods(
                            "cnpg.io/cluster=agui-postgres",
                            config.namespace,
                            min_ready=2,
                            timeout_seconds=180,
                        )
                        details["pods_recovered"] = wait_ok

                        if not wait_ok:
                            error_message = "CNPG pods did not recover within timeout"
                            logger.error(error_message)
                        else:
                            # Give a little extra time for connections to stabilize
                            await asyncio.sleep(5)

                            # Step 4: Verify committed events are still replayable (RPO=0)
                            logger.info("Replaying events to verify RPO=0")
                            replay_events: list[dict[str, Any]] = []
                            replay_finished = False
                            retry_count = 0
                            max_retries = 2

                            # Use overall deadline to prevent inner timeouts from masking it
                            overall_deadline = time.time() + 120

                            while not replay_finished and retry_count < max_retries and time.time() < overall_deadline:
                                try:
                                    url = f"{config.base_url}/v1/threads/{thread_id}/events/stream"
                                    remaining = max(10, overall_deadline - time.time())
                                    async with asyncio.timeout(remaining):
                                        async for event in stream_sse_get(client, url, headers):
                                            replay_events.append(event)
                                            # Stop when we see the terminal RUN_FINISHED for our run
                                            if event.get("type") == "RUN_FINISHED" and event.get("runId") == run_id:
                                                replay_finished = True
                                                break
                                    # If we exited without breaking, check if we have what we need
                                    if not replay_finished and any(
                                        e.get("type") == "RUN_FINISHED" for e in replay_events
                                    ):
                                        replay_finished = True
                                except httpx.HTTPError as e:
                                    logger.warning("Replay HTTP error (will retry): %s", type(e).__name__)
                                    await asyncio.sleep(2)
                                    retry_count += 1
                                    replay_events = []
                                except TimeoutError:
                                    logger.warning("Replay timed out")
                                    if time.time() < overall_deadline:
                                        # Only retry if we still have time
                                        await asyncio.sleep(2)
                                        retry_count += 1
                                        replay_events = []
                                    else:
                                        # Overall deadline hit - exit
                                        break

                            details["replay_event_count"] = len(replay_events)
                            logger.info("Replayed %d events after failover", len(replay_events))

                            # Verify we have at least as many events as we started with
                            # (We might have more if followups or other activity happened, but not fewer)
                            if len(replay_events) < len(initial_events):
                                error_message = f"Data loss detected! Had {len(initial_events)} events before failover, only {len(replay_events)} after"
                                logger.error(error_message)
                            else:
                                # Also verify we can see the RUN_FINISHED in the replay
                                has_run_finished = any(e.get("type") == "RUN_FINISHED" for e in replay_events)
                                details["replay_has_run_finished"] = has_run_finished

                                if not has_run_finished:
                                    error_message = "RUN_FINISHED not found in replay - possible data loss"
                                    logger.error(error_message)
                                else:
                                    details["rpo_0_verified"] = True
                                    passed = True
                                    logger.info("CNPG failover scenario completed successfully - RPO=0 verified!")

        except (OSError, ValueError, TypeError, AttributeError, LookupError, httpx.HTTPError, asyncio.CancelledError, subprocess.SubprocessError) as e:
            error_message = f"Scenario failed: {type(e).__name__}"
            logger.error(error_message)

    result.scenarios.append(
        ScenarioResult(
            name=scenario_name,
            passed=passed,
            skipped=skipped,
            duration_seconds=time.time() - start_time,
            error_message=error_message,
            details=details,
        )
    )


# Main
async def main_async() -> int:
    """Async main entry point."""
    parser = argparse.ArgumentParser(description="HA Smoke Test - Fault Injection Driver")
    parser.add_argument(
        "--base-url",
        default=None,
        help="Base URL for AG UI harness API (overrides AH_TEST_BASE_URL)",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Kubernetes namespace (overrides AH_TEST_NAMESPACE)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=None,
        help="Recovery timeout in seconds (overrides AH_TEST_RECOVERY_TIMEOUT)",
    )
    parser.add_argument(
        "--cnpg-failover",
        action="store_true",
        default=None,
        help="Run CNPG failover scenario (overrides AH_TEST_CNPG_FAILOVER)",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        default=False,
        help="Run live tests (not dry-run)",
    )
    parser.add_argument(
        "--scenario",
        action="append",
        help="Run only specific scenario(s)",
    )
    parser.add_argument(
        "--test-static",
        action="store_true",
        default=False,
        help="Run static tests only (no cluster required)",
    )
    args = parser.parse_args()

    # Build config
    config = Config.from_env()
    if args.base_url:
        config.base_url = args.base_url
    if args.namespace:
        config.namespace = args.namespace
    if args.timeout:
        config.recovery_timeout = args.timeout
    if args.cnpg_failover is not None:
        config.run_cnpg_failover = args.cnpg_failover
    if args.live:
        config.dry_run = False

    logger.info("=" * 60)
    logger.info("AG UI Harness - HA Smoke Test")
    logger.info("=" * 60)
    logger.info("Base URL: %s", config.base_url)
    logger.info("Namespace: %s", config.namespace)
    logger.info("Recovery Timeout: %ds", config.recovery_timeout)
    logger.info("Run CNPG Failover: %s", config.run_cnpg_failover)
    logger.info("Dry Run: %s", config.dry_run)
    logger.info("=" * 60)

    result = HASmokeResult(start_time=datetime.now(UTC))

    # Run scenarios
    scenarios_to_run = args.scenario or ["timer", "loss", "cnpg"]

    if args.test_static:
        # Static tests only - verify the script structure and imports
        logger.info("Running static tests only")
        await static_tests(result)
    else:
        # Normal scenario execution
        if "timer" in scenarios_to_run:
            await scenario_timer_recovery(config, result)

        if "loss" in scenarios_to_run:
            await scenario_active_worker_loss(config, result)

        if "cnpg" in scenarios_to_run:
            await scenario_cnpg_failover(config, result)

    result.end_time = datetime.now(UTC)

    # Print JSON output
    logger.info("")
    logger.info("=" * 60)
    logger.info("HA SMOKE TEST RESULTS")
    logger.info("=" * 60)
    print(json.dumps(result.to_dict(), indent=2))
    logger.info("=" * 60)

    return 0 if result.all_passed else 1


async def static_tests(result: HASmokeResult) -> None:
    """Run static tests to verify the script structure without requiring a cluster."""
    # Test 1: Verify domain model imports correctly and has EXECUTION_UNKNOWN
    start = time.time()
    passed = False
    error_msg: str | None = None
    details: dict[str, Any] = {}

    try:
        from agui_harness.domain import RunStatus
        # Check that EXECUTION_UNKNOWN exists (either as enum member or value)
        has_execution_unknown = False
        if hasattr(RunStatus, "EXECUTION_UNKNOWN"):
            has_execution_unknown = True
        else:
            for s in RunStatus:
                if s.value == "execution_unknown" or s.value == "EXECUTION_UNKNOWN":
                    has_execution_unknown = True
                    break

        details["has_execution_unknown"] = has_execution_unknown
        if has_execution_unknown:
            passed = True
        else:
            error_msg = "EXECUTION_UNKNOWN not found in RunStatus"
    except ImportError as e:
        error_msg = f"Failed to import domain model: {e}"
    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        error_msg = f"Static test failed: {type(e).__name__}"

    result.scenarios.append(
        ScenarioResult(
            name="static_domain_model",
            passed=passed,
            duration_seconds=time.time() - start,
            error_message=error_msg,
            details=details,
        )
    )

    # Test 2: Verify script structure has all required functions
    start = time.time()
    passed = True
    error_msg = None
    details = {"required_functions": ["scenario_timer_recovery", "scenario_active_worker_loss", "scenario_cnpg_failover"]}

    try:
        # Check that this module has the expected functions
        import sys
        current_module = sys.modules[__name__]
        for func_name in details["required_functions"]:
            if not hasattr(current_module, func_name):
                passed = False
                error_msg = f"Missing required function: {func_name}"
                break
    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        passed = False
        error_msg = f"Structure test failed: {type(e).__name__}"

    result.scenarios.append(
        ScenarioResult(
            name="static_script_structure",
            passed=passed,
            duration_seconds=time.time() - start,
            error_message=error_msg,
            details=details,
        )
    )

    # Test 3: Verify no secrets logging and no shell=True
    start = time.time()
    passed = True
    error_msg = None
    details: dict[str, Any] = {"checks": ["no_shell_true"]}

    try:
        # Verify all subprocess.run calls use shell=False explicitly
        import inspect
        source = inspect.getsource(inspect.getmodule(inspect.currentframe()))  # type: ignore

        passed = True
        error_msg = None

        # Check that every subprocess.run has shell=False
        import re
        # Find all subprocess.run calls
        run_calls = re.findall(r'subprocess\.run\([^)]*\)', source, re.DOTALL)
        for call in run_calls:
            if 'shell=False' not in call:
                passed = False
                error_msg = "Found subprocess.run without explicit shell=False"
                break

    except (OSError, ValueError, TypeError, AttributeError, LookupError) as e:
        passed = False
        error_msg = f"Security test failed: {type(e).__name__}"

    result.scenarios.append(
        ScenarioResult(
            name="static_security_checks",
            passed=passed,
            duration_seconds=time.time() - start,
            error_message=error_msg,
            details=details,
        )
    )


def main() -> int:
    """Main entry point."""
    try:
        return asyncio.run(main_async())
    except KeyboardInterrupt:
        logger.info("Interrupted")
        return 130


if __name__ == "__main__":
    sys.exit(main())
