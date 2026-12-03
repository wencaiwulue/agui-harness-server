from abc import abstractmethod
from dataclasses import dataclass
from typing import Protocol

from agui_harness.domain import WorkspaceLease


@dataclass(frozen=True)
class Workspace:
    id: str
    user_id: str
    name: str
    pvc_name: str
    workspace_path: str
    home_path: str


class WorkspaceProvider(Protocol):
    @abstractmethod
    def resolve(self, user_id: str, name: str) -> Workspace:
        ...

    @abstractmethod
    async def acquire(self, user_id: str, name: str, generation: int, execution_token: str) -> WorkspaceLease:
        ...

    @abstractmethod
    async def renew(self, lease: WorkspaceLease, execution_token: str) -> WorkspaceLease:
        ...

    @abstractmethod
    async def release(self, lease: WorkspaceLease) -> None:
        ...
