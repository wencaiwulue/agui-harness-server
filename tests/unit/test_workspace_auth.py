import pytest
from fastapi import Request
from agui_harness.api.auth import current_user
from agui_harness.errors import HarnessError
from agui_harness.workspace.pvc import PvcWorkspaceProvider


def test_rejects_missing_user_header():
    request = Request({"type": "http", "headers": []})
    with pytest.raises(HarnessError) as error:
        current_user(request)
    assert error.value.http_status == 401


def test_only_default_workspace_is_auto_created():
    provider = PvcWorkspaceProvider(pvc_prefix="ah-user", named={})
    workspace = provider.resolve("alice", "default")
    assert workspace.pvc_name == "ah-user-alice"
    assert workspace.workspace_path == "/workspaces/default"
    with pytest.raises(HarnessError) as error:
        provider.resolve("alice", "../other")
    assert error.value.http_status == 400
