from __future__ import annotations

from typing import Any, Protocol

from agui_harness.domain import CredentialLease


class CredentialBroker(Protocol):
    async def issue(self, scope: dict[str, Any]) -> CredentialLease: ...

    async def revoke(self, lease: CredentialLease) -> None: ...
