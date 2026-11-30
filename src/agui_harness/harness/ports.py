from typing import Any, Protocol


class Sandbox(Protocol):
    async def execute(
        self,
        tool: str,
        input: dict[str, Any],
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Execute one fixed tool without receiving model credentials."""
        ...
