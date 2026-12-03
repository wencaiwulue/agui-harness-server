import re

from agui_harness.domain import WorkspaceLease
from agui_harness.errors import HarnessError
from agui_harness.ports.workspace import Workspace

NAME = re.compile(r"[a-z0-9][-a-z0-9]{0,62}")


class PvcWorkspaceProvider:
    def __init__(self, pvc_prefix: str, named: dict[str, str], store=None):
        self.pvc_prefix = pvc_prefix
        self.named = named
        self.store = store
        self.leases: dict[tuple[str, str], WorkspaceLease] = {}

    def resolve(self, user_id: str, name: str) -> Workspace:
        if not NAME.fullmatch(name):
            raise HarnessError("INVALID_WORKSPACE", "invalid workspace name", 400)
        if name != "default" and name not in self.named:
            raise HarnessError("WORKSPACE_NOT_FOUND", "workspace not found", 404)
        pvc = self.named.get(name, f"{self.pvc_prefix}-{user_id}")
        return Workspace(f"{user_id}:{name}", user_id, name, pvc, f"/workspaces/{name}", "/home/harness")

    async def acquire(self, user_id: str, name: str, generation: int, execution_token: str) -> WorkspaceLease:
        workspace = self.resolve(user_id, name)
        if self.store is not None:
            return await self.store.acquire_workspace_lease(
                user_id, workspace.id, workspace.pvc_name, workspace.workspace_path,
                generation, execution_token,
            )
        lease = WorkspaceLease(
            user_id, workspace.id, workspace.pvc_name, generation, execution_token,
            workspace.workspace_path,
        )
        self.leases[(user_id, name)] = lease
        return lease

    async def renew(self, lease: WorkspaceLease, execution_token: str) -> WorkspaceLease:
        if self.store is not None:
            return await self.store.renew_workspace_lease(lease, execution_token)
        current = self.leases.get((lease.user_id, lease.workspace_id.split(":", 1)[1]))
        if current is None or current.generation != lease.generation:
            raise HarnessError("FENCED", "stale workspace lease", 409)
        renewed = WorkspaceLease(
            lease.user_id, lease.workspace_id, lease.pvc_name,
            lease.generation, execution_token, lease.workspace_path,
        )
        self.leases[(lease.user_id, lease.workspace_id.split(":", 1)[1])] = renewed
        return renewed

    async def release(self, lease: WorkspaceLease) -> None:
        if self.store is not None:
            await self.store.release_workspace_lease(lease)
            return
        key = (lease.user_id, lease.workspace_id.split(":", 1)[1])
        current = self.leases.get(key)
        if current is not None and current.execution_token != lease.execution_token:
            raise HarnessError("FENCED", "stale workspace lease", 409)
        self.leases.pop(key, None)
