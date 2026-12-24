import json
import time

from db import _db_connect
from settings import _env_float, _env_int

INCIDENT_TEMP_C = _env_float("INCIDENT_TEMP_C", 85.0)
INCIDENT_CONFIRM_TICKS = max(_env_int("INCIDENT_CONFIRM_TICKS", 2), 1)
_open_incidents: dict[tuple, dict] = {}
_incident_flap: dict[tuple, int] = {}
_incident_backlog: list[dict] = []


def _pseudonym_maps(snapshot: dict) -> tuple[dict, dict]:
    """Stable name → pseudonym maps for k3s and PVE nodes (sorted by real name)."""
    cluster_nodes = (snapshot.get("cluster") or {}).get("nodes") or []
    pve_nodes = (snapshot.get("pve") or {}).get("nodes") or []
    k3s_map = {n.get("name"): f"node-{i+1}" for i, n in enumerate(sorted(cluster_nodes, key=lambda x: x.get("name") or ""))}
    pve_map = {n.get("name"): f"pve-{chr(ord('A') + i)}" for i, n in enumerate(sorted(pve_nodes, key=lambda x: x.get("name") or ""))}
    return k3s_map, pve_map


def _public_view(snapshot: dict) -> dict:
    """Return a public-safe copy of a metrics snapshot.

    Replaces internal hostnames/IPs with stable pseudonyms so the dashboard
    keeps its shape (node count, per-node metrics, mappings) without leaking
    actual k3s/Proxmox topology to the public site.
    """
    if not snapshot:
        return snapshot
    s = json.loads(json.dumps(snapshot))

    cluster_nodes = (s.get("cluster") or {}).get("nodes") or []
    pve_nodes = (s.get("pve") or {}).get("nodes") or []

    k3s_map, pve_map = _pseudonym_maps(s)

    if s.get("k8s_node") in k3s_map:
        s["k8s_node"] = k3s_map[s["k8s_node"]]
    s["host"] = s.get("k8s_node") or "node"

    for n in cluster_nodes:
        n["name"] = k3s_map.get(n.get("name"), n.get("name"))
        n["internal_ip"] = None
        if n.get("pve_host") in pve_map:
            n["pve_host"] = pve_map[n["pve_host"]]
        hm = n.get("host_metrics")
        if isinstance(hm, dict):
            if hm.get("k8s_node") in k3s_map:
                hm["k8s_node"] = k3s_map[hm["k8s_node"]]
            hm["host"] = n["name"]

    for n in pve_nodes:
        n["name"] = pve_map.get(n.get("name"), n.get("name"))

    if isinstance(s.get("pve"), dict):
        s["pve"].pop("vm_ip_map", None)

    return s


def _db_incident_insert(inc: dict) -> int:
    with _db_connect() as conn:
        cur = conn.execute(
            """
            INSERT INTO public_incidents (type, target, target_real, detail, started_ts, ended_ts)
            VALUES (%s, %s, %s, %s, %s, %s) RETURNING id
            """,
            (inc["type"], inc["target"], inc.get("target_real"), inc.get("detail"), inc["started_ts"], inc.get("ended_ts")),
        )
        return int(cur.fetchone()["id"])


def _db_incident_close(db_id: int, ended_ts: int):
    with _db_connect() as conn:
        conn.execute("UPDATE public_incidents SET ended_ts = %s WHERE id = %s", (ended_ts, db_id))


def _db_recent_incidents(limit: int) -> list[dict]:
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT type, target, detail, started_ts, ended_ts
            FROM public_incidents
            WHERE ended_ts IS NOT NULL
            ORDER BY started_ts DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return [dict(row) for row in rows]


def _db_probe() -> bool:
    try:
        with _db_connect() as conn:
            conn.execute("SELECT 1")
        return True
    except Exception:
        return False


def _incident_conditions(snapshot: dict, db_ok: bool) -> dict:
    """Currently-failing conditions keyed by (type, real_target). Targets are pseudonymized."""
    k3s_map, pve_map = _pseudonym_maps(snapshot)
    conds: dict[tuple, dict] = {}

    for n in (snapshot.get("cluster") or {}).get("nodes") or []:
        name = n.get("name") or "?"
        if not n.get("ready"):
            conds[("node_down", name)] = {
                "type": "node_down",
                "target": k3s_map.get(name, "node-?"),
                "target_real": name,
                "detail": "k3s node reported not ready",
            }

    for p in (snapshot.get("pve") or {}).get("nodes") or []:
        name = p.get("name") or "?"
        pseudo = pve_map.get(name, "pve-?")
        if p.get("status") != "online":
            conds[("pve_down", name)] = {
                "type": "pve_down",
                "target": pseudo,
                "target_real": name,
                "detail": "Proxmox node offline",
            }
        elif p.get("temp") is not None and p["temp"] >= INCIDENT_TEMP_C:
            conds[("temp_high", name)] = {
                "type": "temp_high",
                "target": pseudo,
                "target_real": name,
                "detail": f"CPU at {p['temp']:.0f} C (threshold {INCIDENT_TEMP_C:.0f} C)",
            }

    if not db_ok:
        conds[("db_down", "postgres")] = {
            "type": "db_down",
            "target": "database",
            "target_real": "postgres",
            "detail": "metrics database unreachable, live view unaffected",
        }

    return conds


def _step_incidents(conds: dict):
    """Debounced open/close state machine. Persistence is best-effort and retried."""
    now = int(time.time())

    for key, info in conds.items():
        if key in _open_incidents:
            _open_incidents[key]["clear_count"] = 0
            _open_incidents[key]["detail"] = info["detail"]
            continue
        _incident_flap[key] = _incident_flap.get(key, 0) + 1
        if _incident_flap[key] >= INCIDENT_CONFIRM_TICKS:
            _incident_flap.pop(key, None)
            _open_incidents[key] = {**info, "started_ts": now, "db_id": None, "clear_count": 0}
            print(f"incident open: {info['type']} {info['target_real']}", flush=True)

    for key in list(_incident_flap):
        if key not in conds:
            _incident_flap.pop(key, None)

    for key, inc in list(_open_incidents.items()):
        if key in conds:
            continue
        inc["clear_count"] += 1
        if inc["clear_count"] >= INCIDENT_CONFIRM_TICKS:
            _open_incidents.pop(key, None)
            inc["ended_ts"] = now
            print(f"incident closed: {inc['type']} {inc['target_real']}", flush=True)
            _incident_backlog.append(inc)


def _persist_incidents():
    """Push open incidents and closed backlog to the DB; safe to fail (retried next tick)."""
    for inc in _open_incidents.values():
        if inc["db_id"] is None:
            try:
                inc["db_id"] = _db_incident_insert(inc)
            except Exception:
                return
    while _incident_backlog:
        inc = _incident_backlog[0]
        try:
            if inc.get("db_id") is not None:
                _db_incident_close(inc["db_id"], inc["ended_ts"])
            else:
                _db_incident_insert(inc)
            _incident_backlog.pop(0)
        except Exception:
            return


def _open_incidents_public() -> list[dict]:
    items = [
        {"type": inc["type"], "target": inc["target"], "detail": inc["detail"], "started_ts": inc["started_ts"]}
        for inc in _open_incidents.values()
    ]
    items.sort(key=lambda item: item["started_ts"])
    return items
