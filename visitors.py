import asyncio
import time

from fastapi import Request

from db import _db_connect
from sse import _broadcast, _console_clients, _sse_message

_req_event_buffer: list = []


def _should_track_request(request: Request, status_code: int) -> bool:
    path = request.url.path
    if request.method != "GET" or status_code >= 500:
        return False
    if path.startswith("/api/") or path.startswith("/media/"):
        return False
    ua = request.headers.get("user-agent", "")
    if ua.startswith("kube-probe/"):
        return False
    return path in {"/", "/history", "/console"}


def _request_country_code(request: Request) -> str | None:
    for header in ("cf-ipcountry", "x-vercel-ip-country", "x-country-code"):
        code = request.headers.get(header, "").strip().upper()
        if code and code not in {"XX", "T1"}:
            return code
    return None


def _mask_ip(ip: str) -> str:
    if not ip or ip == "unknown":
        return "unknown"
    if ":" in ip:
        parts = [part for part in ip.split(":") if part]
        return f"{':'.join(parts[:2])}::" if parts else "::"
    parts = ip.split(".")
    if len(parts) == 4:
        return f"{parts[0]}.{parts[1]}.{parts[2]}.x"
    return ip


def _request_event(request: Request, client_ip: str) -> dict:
    return {
        "ts": int(time.time()),
        "method": request.method,
        "path": request.url.path,
        "client_ip": client_ip,
        "country_code": _request_country_code(request),
        "user_agent": (request.headers.get("user-agent", "") or "")[:240],
    }


async def _flush_loop():
    while True:
        await asyncio.sleep(0.5)
        if not _req_event_buffer:
            continue
        batch = _req_event_buffer[:]
        del _req_event_buffer[:]
        try:
            await asyncio.to_thread(_db_insert_requests_batch, batch)
        except Exception as exc:
            print(f"flush error: {exc}", flush=True)


async def _record_request(event: dict):
    _req_event_buffer.append(event)
    public_event = dict(event)
    public_event["client_ip"] = _mask_ip(event["client_ip"])
    await _broadcast(_console_clients, _sse_message(public_event))


def _db_insert_requests_batch(events: list[dict]):
    with _db_connect() as conn, conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO request_events (ts, method, path, client_ip, country_code, user_agent) VALUES (%s, %s, %s, %s, %s, %s)",
            [
                (e["ts"], e["method"], e["path"], e["client_ip"], e.get("country_code"), e.get("user_agent"))
                for e in events
            ],
        )


def _serialize_request_row(row: dict) -> dict:
    return {
        "id": row["id"],
        "ts": row["ts"],
        "method": row["method"],
        "path": row["path"],
        "client_ip": _mask_ip(row["client_ip"]),
        "country_code": row["country_code"],
        "user_agent": row["user_agent"],
    }


def _db_recent_requests(limit: int) -> list[dict]:
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT id, ts, method, path, client_ip, country_code, user_agent
            FROM request_events
            ORDER BY id DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return [_serialize_request_row(row) for row in rows]
