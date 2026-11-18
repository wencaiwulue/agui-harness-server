from dataclasses import dataclass
from typing import Any


@dataclass
class TurnServices:
    runs: Any
    approvals: Any
    inbox: Any = None


_services: TurnServices | None = None


def configure_services(runs: Any, approvals: Any, inbox: Any = None) -> None:
    global _services
    _services = TurnServices(runs, approvals, inbox)


def get_services() -> TurnServices:
    if _services is None:
        raise RuntimeError("Temporal services are not configured")
    return _services
