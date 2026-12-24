"""Fleet subsystem: multi-host metrics ingest, history, alerts, topology.

Separate from the public dashboard so the existing site at stats.milescoviello.com is
untouched. All routes are auth-gated (bearer token). Schema lives in its own
fleet_* tables sharing the homelab-stats Postgres.
"""

from __future__ import annotations

import io
import os
import secrets
import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse, PlainTextResponse
from psycopg.types.json import Jsonb

from fleet_auth import _hash_token, require_admin, require_bootstrap, require_host_key
from fleet_metrics import _flatten_metrics, _latest_sample, _set_latest
from fleet_store import BASE_DIR, HOST_DOWN_AFTER_SECONDS, SAMPLE_RETENTION_RAW_SECONDS, _db


router = APIRouter(prefix="/api/fleet/v1", tags=["fleet"])


@router.get("/status")
async def fleet_status(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        hosts = conn.execute("SELECT COUNT(*) AS n FROM fleet_hosts").fetchone()["n"]
        active = conn.execute(
            "SELECT COUNT(*) AS n FROM fleet_hosts WHERE last_seen >= %s",
            (int(time.time()) - HOST_DOWN_AFTER_SECONDS,),
        ).fetchone()["n"]
        alerts = conn.execute("SELECT COUNT(*) AS n FROM fleet_alerts WHERE cleared_at IS NULL").fetchone()["n"]
        samples = conn.execute("SELECT COUNT(*) AS n FROM fleet_samples").fetchone()["n"]
    return {
        "hosts": hosts,
        "active_hosts": active,
        "open_alerts": alerts,
        "samples_stored": samples,
        "retention_raw_days": SAMPLE_RETENTION_RAW_SECONDS // 86400,
        "host_down_after_s": HOST_DOWN_AFTER_SECONDS,
    }


@router.post("/register")
async def fleet_register(payload: dict, _: str = Depends(require_bootstrap)) -> dict[str, Any]:
    host_uuid = (payload.get("host_uuid") or "").strip()
    hostname = (payload.get("hostname") or "").strip()
    if not host_uuid or not hostname:
        raise HTTPException(status_code=400, detail="host_uuid and hostname required")

    now = int(time.time())
    fields = {
        "host_uuid": host_uuid,
        "hostname": hostname,
        "ip": (payload.get("ip") or "").strip() or None,
        "tailscale_ip": (payload.get("tailscale_ip") or "").strip() or None,
        "os": (payload.get("os") or "").strip() or None,
        "distro": (payload.get("distro") or "").strip() or None,
        "kernel": (payload.get("kernel") or "").strip() or None,
        "arch": (payload.get("arch") or "").strip() or None,
        "agent_version": (payload.get("agent_version") or "").strip() or None,
        "tags": (payload.get("tags") or "").strip() or None,
    }

    with _db() as conn:
        existing = conn.execute(
            "SELECT id FROM fleet_hosts WHERE host_uuid = %s", (host_uuid,)
        ).fetchone()
        if existing:
            host_id = existing["id"]
            conn.execute(
                """UPDATE fleet_hosts SET
                       hostname = %s, ip = COALESCE(%s, ip), tailscale_ip = COALESCE(%s, tailscale_ip),
                       os = COALESCE(%s, os), distro = COALESCE(%s, distro), kernel = COALESCE(%s, kernel),
                       arch = COALESCE(%s, arch), agent_version = COALESCE(%s, agent_version),
                       tags = COALESCE(%s, tags), enabled = TRUE
                   WHERE id = %s""",
                (fields["hostname"], fields["ip"], fields["tailscale_ip"], fields["os"], fields["distro"],
                 fields["kernel"], fields["arch"], fields["agent_version"], fields["tags"], host_id),
            )
            existing_key = conn.execute(
                "SELECT id FROM fleet_api_keys WHERE host_id = %s AND kind = 'host'",
                (host_id,),
            ).fetchone()
            if existing_key:
                conn.execute("DELETE FROM fleet_api_keys WHERE id = %s", (existing_key["id"],))
        else:
            row = conn.execute(
                """INSERT INTO fleet_hosts (host_uuid, hostname, ip, tailscale_ip, os, distro,
                                            kernel, arch, agent_version, tags, registered_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                (fields["host_uuid"], fields["hostname"], fields["ip"], fields["tailscale_ip"],
                 fields["os"], fields["distro"], fields["kernel"], fields["arch"],
                 fields["agent_version"], fields["tags"], now),
            ).fetchone()
            host_id = row["id"]

        token = secrets.token_urlsafe(32)
        conn.execute(
            """INSERT INTO fleet_api_keys (host_id, key_hash, kind, label, created_at)
               VALUES (%s, %s, 'host', %s, %s)""",
            (host_id, _hash_token(token), f"agent for {hostname}", now),
        )

    return {
        "host_id": host_id,
        "host_uuid": host_uuid,
        "api_key": token,
        "ingest_path": "/api/fleet/v1/ingest",
    }


@router.post("/ingest")
async def fleet_ingest(payload: dict, host: dict = Depends(require_host_key)) -> dict[str, Any]:
    if "ts" not in payload:
        payload["ts"] = int(time.time())
    ts = int(payload["ts"])
    sample_uuid = (payload.get("host_uuid") or "").strip()
    if sample_uuid and sample_uuid != host["host_uuid"]:
        raise HTTPException(status_code=400, detail="host_uuid mismatch")

    with _db() as conn:
        conn.execute(
            "INSERT INTO fleet_samples (host_id, ts, payload) VALUES (%s, %s, %s)",
            (host["host_id"], ts, Jsonb(payload)),
        )
        conn.execute(
            """UPDATE fleet_hosts SET
                   last_seen = %s,
                   agent_version = COALESCE(%s, agent_version),
                   kernel = COALESCE(%s, kernel),
                   distro = COALESCE(%s, distro),
                   os = COALESCE(%s, os),
                   arch = COALESCE(%s, arch)
               WHERE id = %s""",
            (
                ts,
                (payload.get("agent_version") or None),
                (payload.get("kernel") or None),
                (payload.get("distro") or None),
                (payload.get("os") or None),
                (payload.get("arch") or None),
                host["host_id"],
            ),
        )
        conn.execute("UPDATE fleet_api_keys SET last_used = %s WHERE id = %s", (ts, host["key_id"]))

    await _set_latest(host["host_id"], payload)
    return {"ok": True}


def _host_row_to_dict(row: dict, latest: dict | None) -> dict[str, Any]:
    now = int(time.time())
    last_seen = row["last_seen"] or 0
    up = last_seen and (now - last_seen) <= HOST_DOWN_AFTER_SECONDS
    return {
        "id": row["id"],
        "host_uuid": row["host_uuid"],
        "hostname": row["hostname"],
        "display_name": row["display_name"],
        "ip": row["ip"],
        "tailscale_ip": row["tailscale_ip"],
        "os": row["os"],
        "distro": row["distro"],
        "kernel": row["kernel"],
        "arch": row["arch"],
        "agent_version": row["agent_version"],
        "tags": [t for t in (row["tags"] or "").split(",") if t],
        "location_tag": row["location_tag"],
        "lat": row["lat"],
        "lon": row["lon"],
        "floorplan_id": row["floorplan_id"],
        "floorplan_x": row["floorplan_x"],
        "floorplan_y": row["floorplan_y"],
        "topology_group": row["topology_group"],
        "notes": row["notes"],
        "registered_at": row["registered_at"],
        "last_seen": last_seen or None,
        "up": bool(up),
        "stale_seconds": (now - last_seen) if last_seen else None,
        "enabled": row["enabled"],
        "latest": latest,
    }


@router.get("/hosts")
async def fleet_hosts_list(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        rows = conn.execute(
            "SELECT * FROM fleet_hosts ORDER BY enabled DESC, COALESCE(last_seen, 0) DESC, hostname ASC"
        ).fetchall()
    return {"hosts": [_host_row_to_dict(r, _latest_sample.get(r["id"])) for r in rows]}


@router.get("/hosts/{host_id}")
async def fleet_host_detail(host_id: int, _: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        row = conn.execute("SELECT * FROM fleet_hosts WHERE id = %s", (host_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="host not found")
    return _host_row_to_dict(row, _latest_sample.get(host_id))


@router.patch("/hosts/{host_id}")
async def fleet_host_update(host_id: int, payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    allowed = {"display_name", "tags", "location_tag", "lat", "lon",
               "floorplan_id", "floorplan_x", "floorplan_y", "topology_group",
               "notes", "enabled"}
    sets: list[str] = []
    vals: list[Any] = []
    for key, value in payload.items():
        if key in allowed:
            sets.append(f"{key} = %s")
            vals.append(value)
    if not sets:
        raise HTTPException(status_code=400, detail="no allowed fields provided")
    vals.append(host_id)
    with _db() as conn:
        cur = conn.execute(
            f"UPDATE fleet_hosts SET {', '.join(sets)} WHERE id = %s RETURNING *",
            tuple(vals),
        )
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="host not found")
    return _host_row_to_dict(row, _latest_sample.get(host_id))


@router.delete("/hosts/{host_id}")
async def fleet_host_delete(host_id: int, _: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        cur = conn.execute("DELETE FROM fleet_hosts WHERE id = %s", (host_id,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="host not found")
    _latest_sample.pop(host_id, None)
    return {"ok": True}


_HISTORY_WINDOWS = {
    "hour": {"seconds": 3600, "bucket": 30},
    "day": {"seconds": 24 * 3600, "bucket": 300},
    "week": {"seconds": 7 * 24 * 3600, "bucket": 3600},
}


@router.get("/hosts/{host_id}/history")
async def fleet_host_history(
    host_id: int,
    window: str = "day",
    metric: str | None = None,
    _: str = Depends(require_admin),
) -> dict[str, Any]:
    cfg = _HISTORY_WINDOWS.get(window, _HISTORY_WINDOWS["day"])
    cutoff = int(time.time()) - cfg["seconds"]
    bucket = cfg["bucket"]

    with _db() as conn:
        rows = conn.execute(
            """SELECT ((ts / %s)::bigint) * %s AS bucket_ts, payload
               FROM fleet_samples
               WHERE host_id = %s AND ts >= %s
               ORDER BY ts ASC""",
            (bucket, bucket, host_id, cutoff),
        ).fetchall()

    buckets: dict[int, dict[str, list[float]]] = {}
    for r in rows:
        b = int(r["bucket_ts"])
        payload = r["payload"]
        target = buckets.setdefault(b, {})
        for key, value in _flatten_metrics(payload):
            target.setdefault(key, []).append(value)

    series_keys: set[str] = set()
    for b in buckets.values():
        series_keys.update(b.keys())
    if metric:
        series_keys = {m for m in series_keys if m == metric or m.startswith(metric + ".")}

    points: list[dict[str, Any]] = []
    for b in sorted(buckets.keys()):
        entry: dict[str, Any] = {"ts": b}
        for key in series_keys:
            vals = buckets[b].get(key) or []
            entry[key] = round(sum(vals) / len(vals), 3) if vals else None
        points.append(entry)

    return {
        "host_id": host_id,
        "window": window,
        "bucket_seconds": bucket,
        "metrics": sorted(series_keys),
        "points": points,
    }


@router.get("/alerts")
async def fleet_alerts_list(
    include_cleared: bool = False,
    limit: int = 100,
    _: str = Depends(require_admin),
) -> dict[str, Any]:
    safe_limit = max(1, min(int(limit or 100), 1000))
    with _db() as conn:
        if include_cleared:
            rows = conn.execute(
                """SELECT a.*, h.hostname, h.display_name, r.name AS rule_name
                   FROM fleet_alerts a
                   LEFT JOIN fleet_hosts h ON h.id = a.host_id
                   LEFT JOIN fleet_alert_rules r ON r.id = a.rule_id
                   ORDER BY a.fired_at DESC LIMIT %s""",
                (safe_limit,),
            ).fetchall()
        else:
            rows = conn.execute(
                """SELECT a.*, h.hostname, h.display_name, r.name AS rule_name
                   FROM fleet_alerts a
                   LEFT JOIN fleet_hosts h ON h.id = a.host_id
                   LEFT JOIN fleet_alert_rules r ON r.id = a.rule_id
                   WHERE a.cleared_at IS NULL
                   ORDER BY a.fired_at DESC LIMIT %s""",
                (safe_limit,),
            ).fetchall()
    return {"alerts": [dict(r) for r in rows]}


@router.get("/alert-rules")
async def fleet_alert_rules_list(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        rows = conn.execute("SELECT * FROM fleet_alert_rules ORDER BY id ASC").fetchall()
    return {"rules": [dict(r) for r in rows]}


@router.post("/alert-rules")
async def fleet_alert_rules_create(payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    required = ("name", "metric", "op")
    for k in required:
        if not payload.get(k):
            raise HTTPException(status_code=400, detail=f"missing {k}")
    now = int(time.time())
    with _db() as conn:
        row = conn.execute(
            """INSERT INTO fleet_alert_rules (name, host_filter, metric, op, threshold, duration_s, severity, message_tpl, enabled, created_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING *""",
            (
                payload["name"], payload.get("host_filter", "all"), payload["metric"], payload["op"],
                payload.get("threshold"), int(payload.get("duration_s") or 60),
                payload.get("severity", "warning"), payload.get("message_tpl"),
                bool(payload.get("enabled", True)), now,
            ),
        ).fetchone()
    return dict(row)


@router.patch("/alert-rules/{rule_id}")
async def fleet_alert_rules_update(rule_id: int, payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    allowed = {"name", "host_filter", "metric", "op", "threshold", "duration_s", "severity", "message_tpl", "enabled"}
    sets: list[str] = []
    vals: list[Any] = []
    for k, v in payload.items():
        if k in allowed:
            sets.append(f"{k} = %s")
            vals.append(v)
    if not sets:
        raise HTTPException(status_code=400, detail="no allowed fields provided")
    vals.append(rule_id)
    with _db() as conn:
        row = conn.execute(
            f"UPDATE fleet_alert_rules SET {', '.join(sets)} WHERE id = %s RETURNING *",
            tuple(vals),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="rule not found")
    return dict(row)


@router.delete("/alert-rules/{rule_id}")
async def fleet_alert_rules_delete(rule_id: int, _: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        cur = conn.execute("DELETE FROM fleet_alert_rules WHERE id = %s", (rule_id,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="rule not found")
    return {"ok": True}


@router.get("/topology")
async def fleet_topology(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        hosts = conn.execute(
            "SELECT id, hostname, display_name, ip, tailscale_ip, topology_group, location_tag, last_seen FROM fleet_hosts WHERE enabled = TRUE"
        ).fetchall()
        edges = conn.execute("SELECT id, a_host_id, b_host_id, kind, label FROM fleet_topology_edges").fetchall()
    now = int(time.time())
    nodes = []
    for h in hosts:
        last_seen = h["last_seen"] or 0
        up = last_seen and (now - last_seen) <= HOST_DOWN_AFTER_SECONDS
        nodes.append(
            {
                "id": h["id"],
                "label": h["display_name"] or h["hostname"],
                "group": h["topology_group"] or "host",
                "ip": h["ip"],
                "tailscale_ip": h["tailscale_ip"],
                "location": h["location_tag"],
                "up": bool(up),
            }
        )
    return {"nodes": nodes, "edges": [dict(e) for e in edges]}


@router.post("/topology/edges")
async def fleet_topology_add_edge(payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    for k in ("a_host_id", "b_host_id", "kind"):
        if not payload.get(k):
            raise HTTPException(status_code=400, detail=f"missing {k}")
    with _db() as conn:
        row = conn.execute(
            """INSERT INTO fleet_topology_edges (a_host_id, b_host_id, kind, label)
               VALUES (%s, %s, %s, %s) RETURNING *""",
            (int(payload["a_host_id"]), int(payload["b_host_id"]),
             payload["kind"], payload.get("label")),
        ).fetchone()
    return dict(row)


@router.delete("/topology/edges/{edge_id}")
async def fleet_topology_del_edge(edge_id: int, _: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        cur = conn.execute("DELETE FROM fleet_topology_edges WHERE id = %s", (edge_id,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="edge not found")
    return {"ok": True}


@router.get("/floorplans")
async def fleet_floorplans_list(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        rows = conn.execute("SELECT * FROM fleet_floorplans ORDER BY id ASC").fetchall()
    return {"floorplans": [dict(r) for r in rows]}


@router.post("/floorplans")
async def fleet_floorplans_create(payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    now = int(time.time())
    name = (payload.get("name") or "").strip() or f"plan-{now}"
    with _db() as conn:
        if payload.get("is_default"):
            conn.execute("UPDATE fleet_floorplans SET is_default = FALSE")
        row = conn.execute(
            """INSERT INTO fleet_floorplans (name, image_path, width, height, is_default, created_at)
               VALUES (%s, %s, %s, %s, %s, %s) RETURNING *""",
            (name, payload.get("image_path"), int(payload.get("width") or 1000),
             int(payload.get("height") or 600), bool(payload.get("is_default", False)), now),
        ).fetchone()
    return dict(row)


@router.get("/export.csv")
async def fleet_export_csv(host_id: int, window: str = "day", _: str = Depends(require_admin)):
    import csv
    cfg = _HISTORY_WINDOWS.get(window, _HISTORY_WINDOWS["day"])
    cutoff = int(time.time()) - cfg["seconds"]
    with _db() as conn:
        rows = conn.execute(
            "SELECT ts, payload FROM fleet_samples WHERE host_id = %s AND ts >= %s ORDER BY ts ASC",
            (host_id, cutoff),
        ).fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["ts", "cpu_pct", "mem_pct", "disk_root_pct", "cpu_temp", "gpu_temp_max", "net_rx_bps", "net_tx_bps"])
    for r in rows:
        p = r["payload"]
        cpu = p.get("cpu") or {}
        mem = p.get("mem") or {}
        disk_root = next((d for d in p.get("disks") or [] if isinstance(d, dict) and d.get("mount") == "/"), {})
        gpus = p.get("gpu") or []
        gpu_temp = max((g.get("temp") for g in gpus if isinstance(g, dict) and g.get("temp") is not None), default=None)
        nets = p.get("net") or []
        rx = sum((n.get("rx_bps") or 0) for n in nets if isinstance(n, dict))
        tx = sum((n.get("tx_bps") or 0) for n in nets if isinstance(n, dict))
        writer.writerow([
            r["ts"], cpu.get("pct"), mem.get("pct"), disk_root.get("pct"),
            cpu.get("temp"), gpu_temp, rx, tx,
        ])
    return PlainTextResponse(
        buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="fleet-{host_id}-{window}.csv"'},
    )


_AGENT_BINARIES = {
    "fleet-agent-linux-amd64",
    "fleet-agent-linux-arm64",
    "fleet-agent-linux-386",
    "fleet-agent-linux-arm",
    "fleet-agent-windows-amd64.exe",
    "fleet-agent-darwin-amd64",
    "fleet-agent-darwin-arm64",
}


@router.get("/agent/{name}")
async def fleet_agent_binary(name: str):
    """Public download endpoint for agent binaries.

    Auth-free intentionally: agents must be installable on a fresh host before
    they hold any credentials. The bootstrap token (still required for
    registration) is the auth boundary.
    """
    if name not in _AGENT_BINARIES and name != "install.sh":
        raise HTTPException(status_code=404, detail="unknown asset")
    path = BASE_DIR / "agent_dist" / name
    if not path.exists():
        raise HTTPException(status_code=404, detail="binary not packaged in this image")
    return FileResponse(
        path,
        media_type="application/octet-stream" if name != "install.sh" else "text/x-shellscript",
        filename=name,
    )


@router.post("/admin/issue-bootstrap")
async def fleet_admin_issue_bootstrap(_: str = Depends(require_admin)) -> dict[str, Any]:
    """Returns a fresh bootstrap-shaped token by minting a single-use key whose
    hash matches `FLEET_BOOTSTRAP_TOKEN_HASH`. Operationally simpler: just
    return the current bootstrap token from the env so admin can paste into
    the agent installer. Returns 404 if not configured."""
    raw = os.getenv("FLEET_BOOTSTRAP_TOKEN", "").strip()
    if not raw:
        raise HTTPException(status_code=404, detail="bootstrap token not exposed (only hash configured)")
    return {"bootstrap_token": raw}
