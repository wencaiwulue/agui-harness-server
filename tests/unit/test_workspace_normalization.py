import pytest
from agui_harness.temporal.requests import (
    normalize_workspace_id,
    normalize_to_run_agent_input
)


def test_normalize_workspace_id_composite():
    """Test composite workspace IDs like 'alice:default' are normalized correctly."""
    assert normalize_workspace_id("alice:default") == "default"
    assert normalize_workspace_id("bob:my-workspace") == "my-workspace"
    assert normalize_workspace_id("charlie:workspace-with-suffix") == "workspace-with-suffix"


def test_normalize_workspace_id_legacy_plain():
    """Test legacy plain IDs are preserved unchanged."""
    assert normalize_workspace_id("default") == "default"
    assert normalize_workspace_id("my-workspace") == "my-workspace"
    assert normalize_workspace_id("workspace-with-suffix") == "workspace-with-suffix"


def test_normalize_workspace_id_edge_cases():
    """Test edge cases for workspace ID normalization."""
    assert normalize_workspace_id("") == ""  # Should not happen in production
    assert normalize_workspace_id(":") == ""
    assert normalize_workspace_id("alice:") == ""
    assert normalize_workspace_id(":default") == "default"


def test_normalize_to_run_agent_input_normalizes_workspace():
    """Test normalize_to_run_agent_input applies workspace normalization."""
    result = normalize_to_run_agent_input(
        prompt="test",
        thread_id="thread-123",
        run_id="run-456",
        engine="claude_code",
        workspace="alice:default",
        model="claude-3-5-sonnet"
    )

    assert result["forwardedProps"]["workspace"] == "default"


def test_normalize_to_run_agent_input_preserves_legacy_plain():
    """Test normalize_to_run_agent_input preserves legacy plain workspace ID."""
    result = normalize_to_run_agent_input(
        prompt="test",
        thread_id="thread-123",
        run_id="run-456",
        engine="claude_code",
        workspace="default",
        model="claude-3-5-sonnet"
    )

    assert result["forwardedProps"]["workspace"] == "default"
