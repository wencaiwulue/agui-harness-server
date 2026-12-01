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


class SessionCommitGate(Protocol):
    async def wait_for_tool_use(self, session_id: str, tool_use_id: str, *, timeout: float = 10.0) -> None:
        """Return only after the native tool_use transcript entry is durable."""
        ...
