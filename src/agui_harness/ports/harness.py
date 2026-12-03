from collections.abc import AsyncIterator
from typing import Protocol

from agui_harness.domain import (
    CredentialLease,
    HarnessContext,
    HarnessEvent,
    TurnCommand,
)


class HarnessDriver(Protocol):
    async def run(self, command: TurnCommand) -> AsyncIterator[HarnessEvent]: ...

    async def cancel(self) -> None: ...

    async def close(self) -> None: ...


class HarnessFactory(Protocol):
    def create(self, context: HarnessContext, credentials: CredentialLease) -> HarnessDriver: ...
