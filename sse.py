import asyncio
import json

from fastapi.responses import StreamingResponse

_metrics_clients: set = set()
_console_clients: set = set()


def _sse_message(payload: dict) -> str:
    return f"data: {json.dumps(payload)}\n\n"


async def _broadcast(clients: set, message: str):
    dead = set()
    for queue in list(clients):
        try:
            queue.put_nowait(message)
        except Exception:
            dead.add(queue)
    clients.difference_update(dead)


def _stream_from_queue(queue: asyncio.Queue, clients: set):
    async def gen():
        try:
            while True:
                try:
                    yield await asyncio.wait_for(queue.get(), timeout=25)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            clients.discard(queue)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
