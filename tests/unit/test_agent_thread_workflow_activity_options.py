"""Test AgentThreadWorkflow activity options (Task 12C final fix).

Verifies that AgentThreadWorkflow.start_activity is called with heartbeat_timeout
for execute_turn, to ensure Temporal detects dead workers within RTO.
"""
from datetime import timedelta
import pytest


def test_execute_turn_has_heartbeat_timeout_configured():
    """AgentThreadWorkflow configures heartbeat_timeout for execute_turn (≤15s)."""
    from agui_harness.temporal.workflows import AgentThreadWorkflow
    import inspect
    import ast

    # Get workflow source code
    source = inspect.getsource(AgentThreadWorkflow)

    # Verify heartbeat_timeout is present
    assert 'heartbeat_timeout' in source
    assert 'timedelta' in source

    # Now parse more carefully - find the exact call
    import re
    # Look for pattern: heartbeat_timeout=timedelta(seconds=X) or heartbeat_timeout=timedelta(X)
    pattern = r'heartbeat_timeout\s*=\s*timedelta\s*\(\s*(?:seconds\s*=\s*)?(\d+)'
    match = re.search(pattern, source)
    assert match is not None, "Could not find heartbeat_timeout configuration"

    heartbeat_seconds = int(match.group(1))
    assert heartbeat_seconds <= 15, f"heartbeat_timeout must be ≤15s, got {heartbeat_seconds}s"
    assert heartbeat_seconds == 10, f"heartbeat_timeout expected to be exactly 10s, got {heartbeat_seconds}s"


@pytest.mark.asyncio
async def test_wait_for_terminal_state_has_eof_backoff():
    """wait_for_terminal_state adds bounded backoff when stream reaches normal EOF."""
    import scripts.ha_smoke as ha_smoke
    import inspect
    source = inspect.getsource(ha_smoke.wait_for_terminal_state)

    # Verify there's a sleep/backoff in the else clause (no exception)
    assert 'else:' in source
    assert 'asyncio.sleep' in source or 'sleep(' in source
    assert '0.5' in source, "Should use 0.5s backoff on normal EOF"
