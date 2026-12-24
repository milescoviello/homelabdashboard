import asyncio
import csv
import io
import ipaddress
import time
import warnings
from contextlib import asynccontextmanager, suppress

import psutil
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, PlainTextResponse

import fleet
import fleet_floorplans
import fleet_gate
import fleet_jobs
import fleet_pages
import fleet_rollups
import fleet_store
from db import _db_insert_snapshot, _db_total_requests, _init_db
from history import _db_history_points, _db_history_summary
from guestbook import (
    _db_guestbook_counts, _db_guestbook_last_submit_ts, _db_guestbook_moderate, _db_guestbook_pending,
    _db_guestbook_public, _db_guestbook_submit, _require_mod_token, _sanitize_guestbook_text,
)
from incidents import (
    INCIDENT_TEMP_C, _db_probe, _db_recent_incidents, _incident_conditions, _open_incidents_public,
    _persist_incidents, _public_view, _step_incidents,
)
from nodes import _collect_peer_metrics, _k8s_stats, _local_host_metrics
from proxmox import _pve_stats
from settings import (
    BASE_DIR, CONSOLE_LIMIT, GUESTBOOK_MAX_MESSAGE, GUESTBOOK_MAX_NAME, GUESTBOOK_PUBLIC_LIMIT,
    GUESTBOOK_RATE_LIMIT_SECONDS, HISTORY_WINDOWS, K8S_NODE_NAME, LIVE_INTERVAL_SECONDS,
    SNAPSHOT_INTERVAL_SECONDS, _env_int,
)
from site_content import _safe_photo_path
from sse import _broadcast, _console_clients, _metrics_clients, _sse_message, _stream_from_queue
from visitors import (
    _db_insert_requests_batch,
    _db_recent_requests,
    _flush_loop,
    _record_request,
    _req_event_buffer,
    _request_event,
    _should_track_request,
)
from weather import _fetch_weather

warnings.filterwarnings("ignore", category=Warning, module="httpx")


_req_count = 0
_cache: dict = {}
_loop_task: asyncio.Task | None = None
_flush_task: asyncio.Task | None = None
_last_snapshot_write = 0
HISTORY_SUMMARY_CACHE_SECONDS = 60
HISTORY_SERIES_CACHE_SECONDS = 30
_history_summary_cache: dict | None = None
_history_summary_cache_ts: float = 0.0
_history_series_cache: dict = {}
_history_series_cache_ts: dict = {}


RATE_LIMIT_PER_MIN = max(_env_int("RATE_LIMIT_PER_MIN", 120), 10)
_rate_buckets: dict[str, list] = {}
_RATE_EXEMPT_PREFIXES = ("/api/fleet/v1/ingest", "/api/fleet/v1/register", "/api/host")


async def _db_retry_loop():
    """Keep trying to reach the database, forever, without blocking serving."""
    global _req_count
    while True:
        await asyncio.sleep(15)
        if await asyncio.to_thread(_init_db, 5):
            print("DB reachable; schema ready", flush=True)
            with suppress(Exception):
                fleet_store.setup_schema()
            with suppress(Exception):
                _req_count = await asyncio.to_thread(_db_total_requests)
            return


_TRUSTED_PROXY_NETS = [
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("127.0.0.0/8"),
]


def _peer_is_trusted(host: str | None) -> bool:
    if not host:
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    return any(ip in net for net in _TRUSTED_PROXY_NETS)


def _request_client_ip(request: Request) -> str:
    peer = request.client.host if request.client else None
    if _peer_is_trusted(peer):
        for header in ("cf-connecting-ip", "x-real-ip", "x-forwarded-for"):
            value = request.headers.get(header, "").strip()
            if value:
                return value.split(",")[0].strip()
    if peer:
        return peer
    return "unknown"


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _req_count, _loop_task, _flush_task

    # _init_db sleeps between retries; on the event loop that stalled the liveness probe on "/".
    db_ready = await asyncio.to_thread(_init_db, 20)
    with suppress(Exception):
        fleet_store.setup_schema()
    _req_count = 0
    with suppress(Exception):
        _req_count = await asyncio.to_thread(_db_total_requests)
    if not db_ready:
        asyncio.create_task(_db_retry_loop())
    _loop_task = asyncio.create_task(_loop())
    _flush_task = asyncio.create_task(_flush_loop())
    fleet_alert_task = asyncio.create_task(fleet_jobs.alert_loop())
    fleet_retention_task = asyncio.create_task(fleet_jobs.retention_loop())
    fleet_rollup_task = asyncio.create_task(fleet_rollups.rollup_loop())
    try:
        yield
    finally:
        for task in (_loop_task, _flush_task, fleet_alert_task, fleet_retention_task, fleet_rollup_task):
            if task:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        if _req_event_buffer:
            with suppress(Exception):
                _db_insert_requests_batch(_req_event_buffer)


app = FastAPI(lifespan=lifespan)
app.include_router(fleet.router)
app.include_router(fleet_floorplans.router)
app.include_router(fleet_pages.pages_router)
app.add_middleware(fleet_gate.FleetGate)


_CSP = (
    "default-src 'self'; "
    "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://unpkg.com; "
    "style-src 'self' 'unsafe-inline' https://unpkg.com; "
    "img-src 'self' data: blob: https://unpkg.com https://tile.openstreetmap.org https://*.tile.openstreetmap.org; "
    "connect-src 'self'; font-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'"
)


@app.middleware("http")
async def _security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("Strict-Transport-Security", "max-age=15552000; includeSubDomains")
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
    response.headers.setdefault("Content-Security-Policy", _CSP)
    return response


@app.middleware("http")
async def _rate_limit(request: Request, call_next):
    path = request.url.path
    if path.startswith(("/api/", "/fleet")) and not any(path.startswith(p) for p in _RATE_EXEMPT_PREFIXES):
        ip = _request_client_ip(request)
        minute = int(time.time() // 60)
        bucket = _rate_buckets.get(ip)
        if bucket and bucket[0] == minute:
            bucket[1] += 1
            if bucket[1] > RATE_LIMIT_PER_MIN:
                return PlainTextResponse(
                    "rate limited",
                    status_code=429,
                    headers={"Retry-After": str(60 - int(time.time() % 60) or 1)},
                )
        else:
            _rate_buckets[ip] = [minute, 1]
            if len(_rate_buckets) > 4096:
                for stale_ip in [k for k, v in _rate_buckets.items() if v[0] != minute]:
                    _rate_buckets.pop(stale_ip, None)
    return await call_next(request)


@app.middleware("http")
async def _count(request: Request, call_next):
    global _req_count

    response = await call_next(request)
    if _should_track_request(request, response.status_code):
        _req_count += 1
        asyncio.create_task(_record_request(_request_event(request, _request_client_ip(request))))
    return response


_public_cache: dict = {}


async def _collect():
    loop = asyncio.get_running_loop()
    self_metrics = await loop.run_in_executor(None, _local_host_metrics)
    now = self_metrics["ts"]

    k8s_data, pve, peer_metrics = await asyncio.gather(
        loop.run_in_executor(None, _k8s_stats),
        _pve_stats(),
        _collect_peer_metrics(),
    )

    vm_name_map = pve.get("vm_ip_map", {})
    pve_host_temps = {n["name"]: n["temp"] for n in pve.get("nodes", [])}
    for k3s_node in k8s_data.get("nodes", []):
        pve_host = vm_name_map.get(k3s_node.get("name", "").lower())
        k3s_node["pve_host"] = pve_host
        k3s_node["pve_host_temp"] = pve_host_temps.get(pve_host) if pve_host else None
        name = k3s_node.get("name")
        if name == K8S_NODE_NAME:
            k3s_node["host_metrics"] = self_metrics
        elif name in peer_metrics:
            k3s_node["host_metrics"] = peer_metrics[name]

    return {
        "ts": now,
        "host": self_metrics["host"],
        "k8s_node": K8S_NODE_NAME,
        "uptime": self_metrics["uptime"],
        "cpu": {"pct": self_metrics["cpu_pct"], "cores": psutil.cpu_count(), "per_core": self_metrics["cpu_per_core"]},
        "mem": {"pct": self_metrics["mem_pct"], "used": self_metrics["mem_used"], "total": self_metrics["mem_total"]},
        "disk": {"pct": self_metrics["disk_pct"], "used": self_metrics["disk_used"], "total": self_metrics["disk_total"]},
        "net": {"in": self_metrics["net_in"], "out": self_metrics["net_out"]},
        "load": self_metrics["load"],
        "specs": self_metrics["specs"],
        "temp": self_metrics["temp"],
        "cluster": k8s_data,
        "pve": pve,
        "requests": _req_count,
    }


async def _loop():
    global _cache, _public_cache, _last_snapshot_write

    while True:
        try:
            snapshot = await _collect()
            _cache = snapshot

            db_ok = await asyncio.to_thread(_db_probe)
            _step_incidents(_incident_conditions(snapshot, db_ok))
            if db_ok:
                await asyncio.to_thread(_persist_incidents)

            _public_cache = _public_view(snapshot)
            _public_cache["incidents_open"] = _open_incidents_public()
            await _broadcast(_metrics_clients, _sse_message(_public_cache))

            if snapshot["ts"] - _last_snapshot_write >= SNAPSHOT_INTERVAL_SECONDS:
                try:
                    await asyncio.to_thread(_db_insert_snapshot, snapshot)
                    _last_snapshot_write = snapshot["ts"]
                except Exception as exc:
                    print(f"snapshot write error: {exc}", flush=True)
        except Exception as exc:
            print(f"collect error: {exc}", flush=True)
        await asyncio.sleep(LIVE_INTERVAL_SECONDS)


@app.get("/api/stream")
async def stream():
    queue = asyncio.Queue(maxsize=10)
    _metrics_clients.add(queue)
    if _public_cache:
        queue.put_nowait(_sse_message(_public_cache))
    return _stream_from_queue(queue, _metrics_clients)


@app.get("/api/console/stream")
async def console_stream():
    queue = asyncio.Queue(maxsize=CONSOLE_LIMIT)
    _console_clients.add(queue)
    return _stream_from_queue(queue, _console_clients)


@app.get("/api/metrics")
async def metrics():
    return _public_cache


@app.get("/api/host")
async def host_metrics(request: Request):
    # Proxied (public) traffic always carries forwarding headers; direct pod and LAN traffic never does.
    forwarded = request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip")
    peer = request.client.host if request.client else None
    if forwarded or not _peer_is_trusted(peer):
        raise HTTPException(status_code=404, detail="Not found")
    return await asyncio.get_running_loop().run_in_executor(None, _local_host_metrics, "api")


@app.get("/api/weather")
async def weather():
    return await _fetch_weather()


@app.get("/api/console/recent")
async def console_recent(limit: int = CONSOLE_LIMIT):
    safe_limit = max(1, min(limit, 200))
    return {"events": await asyncio.to_thread(_db_recent_requests, safe_limit)}


@app.get("/api/history/series")
async def history_series(window: str = "day"):
    safe_window = window if window in HISTORY_WINDOWS else "day"
    now = time.time()
    if safe_window in _history_series_cache and now - _history_series_cache_ts.get(safe_window, 0) < HISTORY_SERIES_CACHE_SECONDS:
        return _history_series_cache[safe_window]
    result = await asyncio.to_thread(_db_history_points, safe_window, _cache)
    _history_series_cache[safe_window] = result
    _history_series_cache_ts[safe_window] = now
    return result


@app.get("/api/history/summary")
async def history_summary():
    global _history_summary_cache, _history_summary_cache_ts
    now = time.time()
    if _history_summary_cache is not None and now - _history_summary_cache_ts < HISTORY_SUMMARY_CACHE_SECONDS:
        return _history_summary_cache
    result = await asyncio.to_thread(_db_history_summary)
    _history_summary_cache = result
    _history_summary_cache_ts = now
    return result


_incidents_cache: dict | None = None
_incidents_cache_ts: float = 0.0
INCIDENTS_CACHE_SECONDS = 15


@app.get("/api/incidents")
async def incidents():
    global _incidents_cache, _incidents_cache_ts
    now = time.time()
    if _incidents_cache is not None and now - _incidents_cache_ts < INCIDENTS_CACHE_SECONDS:
        recent = _incidents_cache
    else:
        try:
            recent = await asyncio.to_thread(_db_recent_incidents, 25)
            _incidents_cache = recent
            _incidents_cache_ts = now
        except Exception:
            recent = _incidents_cache or []
    return {
        "open": _open_incidents_public(),
        "recent": recent,
        "temp_threshold_c": INCIDENT_TEMP_C,
    }


@app.get("/robots.txt")
async def robots():
    return PlainTextResponse(
        "User-agent: *\nDisallow: /api/\nDisallow: /fleet/\nDisallow: /media/\nAllow: /\n"
    )


@app.get("/api/history/export.csv")
async def history_export(window: str = "day"):
    safe_window = window if window in HISTORY_WINDOWS else "day"
    payload = await history_series(safe_window)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(
        ["ts", "cpu_pct", "mem_pct", "disk_pct", "temp", "net_in", "net_out", "cluster_pods", "requests"]
    )
    for point in payload["points"]:
        writer.writerow(
            [
                point["ts"],
                point["cpu_pct"],
                point["mem_pct"],
                point["disk_pct"],
                point["temp"],
                point["net_in"],
                point["net_out"],
                point["cluster_pods"],
                point["requests"],
            ]
        )
    return PlainTextResponse(
        buffer.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="history-{safe_window}.csv"'},
    )


@app.get("/api/guestbook")
async def guestbook_public(limit: int = GUESTBOOK_PUBLIC_LIMIT):
    safe_limit = max(1, min(limit, 50))
    entries = await asyncio.to_thread(_db_guestbook_public, safe_limit)
    return {"entries": entries, "counts": await asyncio.to_thread(_db_guestbook_counts)}


@app.post("/api/guestbook", status_code=201)
async def guestbook_submit(payload: dict, request: Request):
    name = _sanitize_guestbook_text(str(payload.get("name", "")), GUESTBOOK_MAX_NAME)
    message = _sanitize_guestbook_text(str(payload.get("message", "")), GUESTBOOK_MAX_MESSAGE)
    if not name:
        raise HTTPException(status_code=400, detail="Name is required.")
    if not message:
        raise HTTPException(status_code=400, detail="Message is required.")

    client_ip = _request_client_ip(request)
    last_ts = await asyncio.to_thread(_db_guestbook_last_submit_ts, client_ip)
    now = int(time.time())
    if last_ts and now - last_ts < GUESTBOOK_RATE_LIMIT_SECONDS:
        raise HTTPException(
            status_code=429,
            detail=f"Rate limited. Try again in {GUESTBOOK_RATE_LIMIT_SECONDS - (now - last_ts)} seconds.",
        )

    entry_id = await asyncio.to_thread(
        _db_guestbook_submit,
        {"ts": now, "name": name, "message": message, "client_ip": client_ip},
    )
    return {
        "ok": True,
        "id": entry_id,
        "status": "pending",
        "message": "Entry submitted for moderation.",
    }


@app.get("/api/guestbook/moderation")
async def guestbook_moderation(request: Request, limit: int = 50):
    _require_mod_token(request)
    safe_limit = max(1, min(limit, 200))
    return {"entries": await asyncio.to_thread(_db_guestbook_pending, safe_limit)}


@app.post("/api/guestbook/{entry_id}/moderate")
async def guestbook_moderate(entry_id: int, payload: dict, request: Request):
    moderator = _require_mod_token(request)
    action = str(payload.get("action", "")).strip().lower()
    if action not in {"approve", "reject"}:
        raise HTTPException(status_code=400, detail="Action must be approve or reject.")
    changed = await asyncio.to_thread(_db_guestbook_moderate, entry_id, action, moderator)
    if not changed:
        raise HTTPException(status_code=404, detail="Pending entry not found.")
    return {"ok": True, "id": entry_id, "status": "approved" if action == "approve" else "rejected"}


@app.get("/media/{filename:path}")
async def media(filename: str):
    return FileResponse(_safe_photo_path(filename))


@app.get("/")
async def index():
    return FileResponse(BASE_DIR / "index.html")


@app.get("/history")
async def history_page():
    return FileResponse(BASE_DIR / "history.html")


@app.get("/console")
async def console_page():
    return FileResponse(BASE_DIR / "console.html")
