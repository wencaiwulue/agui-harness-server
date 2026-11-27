import asyncio
import json

from agui_harness.domain import StoredEvent


class SseEncoder:
    @staticmethod
    def encode(event: StoredEvent) -> bytes:
        payload = json.dumps(event.payload, separators=(",", ":"))
        return f"id: {event.seq}\nevent: {event.type}\ndata: {payload}\n\n".encode()


class EventStreamer:
    def __init__(self, store):
        self.store = store

    async def run_events(self, thread_id: str, run_id: str | None, after: int = 0):
        cursor = after
        while True:
            events = await self.store.list_events(thread_id, cursor, run_id)
            for event in events:
                cursor = event.seq
                yield event
            if run_id and any(event.type in {"RUN_FINISHED", "RUN_ERROR"} for event in events):
                return
            if not events:
                if run_id:
                    await asyncio.sleep(0.1)
                else:
                    return
