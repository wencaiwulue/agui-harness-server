import re

from fastapi import Request

from agui_harness.errors import HarnessError

USER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}")


def current_user(request: Request) -> str:
    # Get header name from settings if available, default to X-User-ID
    header_name = "X-User-ID"
    if "app" in request.scope:
        app = request.scope["app"]
        if hasattr(app, "state") and hasattr(app.state, "settings"):
            # Make sure we can safely get user_header (avoid issues with mocks)
            try:
                candidate = getattr(app.state.settings, "user_header", header_name)
                # Make sure it's a string before using
                if isinstance(candidate, str):
                    header_name = candidate
            except Exception:  # noqa: BLE001,S110
                # Fall back to default if anything goes wrong
                pass

    value = request.headers.get(header_name, "")
    if not USER_ID.fullmatch(value):
        raise HarnessError("UNAUTHENTICATED", "missing or invalid user identity", 401)
    return value
