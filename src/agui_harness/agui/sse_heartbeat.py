from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import suppress


async def with_sse_heartbeat(
    source: AsyncGenerator[bytes, None],
    interval: float = 15.0
) -> AsyncGenerator[bytes, None]:
    """Emit transport-only heartbeats without cancelling the pending event read."""
    source_iter = aiter(source)
    pending: asyncio.Task[bytes] | None = None

    async def _anext() -> bytes:
        return await anext(source_iter)

    try:
        while True:
            if pending is None:
                pending = asyncio.create_task(_anext())
            try:
                event = await asyncio.wait_for(asyncio.shield(pending), timeout=interval)
            except TimeoutError:
                yield b": heartbeat\n\n"
                continue
            except StopAsyncIteration:
                return
            pending = None
            yield event
    finally:
        if pending is not None:
            pending.cancel()
            with suppress(asyncio.CancelledError, StopAsyncIteration):
                await pending
