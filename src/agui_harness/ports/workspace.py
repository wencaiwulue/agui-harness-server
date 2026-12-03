from abc import abstractmethod
from dataclasses import dataclass
from typing import Protocol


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
