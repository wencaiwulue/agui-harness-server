import re
from fastapi import Request
from agui_harness.errors import HarnessError

USER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}")

def current_user(request: Request) -> str:
    value = request.headers.get("X-User-ID", "")
    if not USER_ID.fullmatch(value):
        raise HarnessError("UNAUTHENTICATED", "missing or invalid user identity", 401)
    return value
