import re

from agui_harness.errors import HarnessError
from agui_harness.ports.workspace import Workspace

NAME = re.compile(r"[a-z0-9][-a-z0-9]{0,62}")


class PvcWorkspaceProvider:
    def __init__(self, pvc_prefix: str, named: dict[str, str]):
        self.pvc_prefix = pvc_prefix
        self.named = named

    def resolve(self, user_id: str, name: str) -> Workspace:
        if not NAME.fullmatch(name):
            raise HarnessError("INVALID_WORKSPACE", "invalid workspace name", 400)
        if name != "default" and name not in self.named:
            raise HarnessError("WORKSPACE_NOT_FOUND", "workspace not found", 404)
        pvc = self.named.get(name, f"{self.pvc_prefix}-{user_id}")
        return Workspace(f"{user_id}:{name}", user_id, name, pvc, f"/workspaces/{name}", "/home/harness")
