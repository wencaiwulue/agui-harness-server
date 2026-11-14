from abc import ABC, abstractmethod
from typing import Protocol
from agui_harness.workspace.pvc import Workspace

class WorkspaceProvider(Protocol):
    @abstractmethod
    def resolve(self, user_id: str, name: str) -> Workspace:
        ...
