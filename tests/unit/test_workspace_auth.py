import pytest
from fastapi import Request

from agui_harness.api.auth import current_user
from agui_harness.config import Settings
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


def test_custom_user_header_from_settings():
    # Create request with custom header, no X-User-ID
    scope = {
        "type": "http",
        "headers": [(b"x-custom-user", b"alice")],
        "app": type("", (), {})()
    }
    scope["app"].state = type("", (), {})()
    scope["app"].state.settings = Settings(user_header="X-Custom-User")
    request = Request(scope)

    user = current_user(request)
    assert user == "alice"

    # X-User-ID should NOT work when custom header is configured
    scope2 = {
        "type": "http",
        "headers": [(b"x-user-id", b"alice")],
        "app": scope["app"]
    }
    request2 = Request(scope2)
    with pytest.raises(HarnessError) as error:
        current_user(request2)
    assert error.value.http_status == 401
