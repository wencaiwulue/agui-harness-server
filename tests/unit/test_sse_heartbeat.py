import asyncio

import pytest

from agui_harness.agui.sse_heartbeat import with_sse_heartbeat


@pytest.mark.asyncio
async def test_heartbeat_does_not_cancel_pending_source():
    async def source():
        await asyncio.sleep(0.02)
        yield b"event\n"

    stream = with_sse_heartbeat(source(), interval=0.005)
    try:
        assert await anext(stream) == b": heartbeat\n\n"
        for _ in range(5):
            event = await anext(stream)
            if event != b": heartbeat\n\n":
                break
        else:
            pytest.fail("source event was not delivered")
        assert event == b"event\n"
    finally:
        await stream.aclose()
