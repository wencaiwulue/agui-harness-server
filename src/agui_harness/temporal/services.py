from dataclasses import dataclass
from typing import Any


@dataclass
class TurnServices:
    runs: Any
    approvals: Any
    inbox: Any = None
    temporal_client: Any = None
    temporal_task_queue: str = "agui-harness"


_services: TurnServices | None = None


def configure_services(runs: Any, approvals: Any, inbox: Any = None, temporal_client: Any = None, temporal_task_queue: str = "agui-harness") -> None:
    global _services
    _services = TurnServices(runs, approvals, inbox, temporal_client, temporal_task_queue)


def get_services() -> TurnServices:
    if _services is None:
        raise RuntimeError("Temporal services are not configured")
    return _services
