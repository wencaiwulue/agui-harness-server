from __future__ import annotations
import asyncio
from typing import AsyncGenerator


async def with_sse_heartbeat(
    source: AsyncGenerator[bytes, None],
    interval: float = 15.0
) -> AsyncGenerator[bytes, None]:
    """
    Wrap an SSE byte stream to emit heartbeat comments after interval seconds without events.
    Heartbeats are never appended to SQLite - they are only for the SSE transport.
    """
    last_event = asyncio.get_event_loop().time()

    # Create an iterator from the source
    source_iter = aiter(source)
    source_exhausted = False
    next_event = None

    while not source_exhausted:
        now = asyncio.get_event_loop().time()
        time_since_last = now - last_event
        time_until_heartbeat = max(0, interval - time_since_last)

        try:
            # Wait for either the next event or a heartbeat timeout
            if next_event is None:
                # Wait for next event with timeout
                next_event = await asyncio.wait_for(
                    anext(source_iter),
                    timeout=time_until_heartbeat
                )
        except asyncio.TimeoutError:
            # Timeout - send heartbeat
            yield b": heartbeat\n\n"
            last_event = asyncio.get_event_loop().time()
            continue
        except StopAsyncIteration:
            # Source is exhausted
            source_exhausted = True
            continue

        # We have an event to yield
        yield next_event
        last_event = asyncio.get_event_loop().time()
        next_event = None

