from __future__ import annotations

import asyncio
from typing import Any


def _safe_dig(obj: Any, path: list[str]) -> Any:
    cur = obj
    for key in path:
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        else:
            return None
    return cur


def extract_metric(payload: dict, metric: str) -> float | None:
    """Resolve a dotted metric name against a sample payload.

    Special composite metrics:
      gpu.temp_max -> max temp across all GPUs
      gpu.util_max -> max utilization
      disk_root.pct -> percent for mount '/'
      zfs.degraded -> count of non-ONLINE pools
      battery.pct_on_battery -> battery.pct if ac_online is false, else None
      host_down -> handled separately (not via this function)
    """
    if metric == "gpu.temp_max":
        gpus = payload.get("gpu") or []
        temps = [g.get("temp") for g in gpus if isinstance(g, dict) and g.get("temp") is not None]
        return float(max(temps)) if temps else None
    if metric == "gpu.util_max":
        gpus = payload.get("gpu") or []
        utils = [g.get("util_pct") for g in gpus if isinstance(g, dict) and g.get("util_pct") is not None]
        return float(max(utils)) if utils else None
    if metric == "disk_root.pct":
        for d in payload.get("disks") or []:
            if isinstance(d, dict) and d.get("mount") == "/":
                v = d.get("pct")
                return float(v) if v is not None else None
        return None
    if metric == "zfs.degraded":
        pools = payload.get("zfs_pools") or []
        return float(sum(1 for p in pools if isinstance(p, dict) and (p.get("state") or "").upper() != "ONLINE"))
    if metric == "battery.pct_on_battery":
        bat = payload.get("battery") or {}
        if isinstance(bat, dict) and bat.get("present") and not bat.get("ac_online"):
            v = bat.get("pct")
            return float(v) if v is not None else None
        return None
    val = _safe_dig(payload, metric.split("."))
    if isinstance(val, (int, float)):
        return float(val)
    return None


def _compare(op: str, value: float, threshold: float) -> bool:
    if op == "gt":
        return value > threshold
    if op == "lt":
        return value < threshold
    if op == "ge":
        return value >= threshold
    if op == "le":
        return value <= threshold
    if op == "eq":
        return value == threshold
    if op == "ne":
        return value != threshold
    return False


_latest_sample: dict[int, dict[str, Any]] = {}
_latest_lock = asyncio.Lock()


async def _set_latest(host_id: int, payload: dict[str, Any]) -> None:
    async with _latest_lock:
        _latest_sample[host_id] = payload


def latest_sample(host_id: int) -> dict[str, Any] | None:
    return _latest_sample.get(host_id)


def _flatten_metrics(payload: dict) -> list[tuple[str, float]]:
    out: list[tuple[str, float]] = []
    cpu = payload.get("cpu") or {}
    for k in ("pct", "load1", "load5", "load15", "freq_mhz", "temp"):
        v = cpu.get(k)
        if isinstance(v, (int, float)):
            out.append((f"cpu.{k}", float(v)))
    mem = payload.get("mem") or {}
    for k in ("pct", "used", "available", "swap_used"):
        v = mem.get(k)
        if isinstance(v, (int, float)):
            out.append((f"mem.{k}", float(v)))
    for d in payload.get("disks") or []:
        if isinstance(d, dict):
            mount = d.get("mount")
            v = d.get("pct")
            if mount == "/" and isinstance(v, (int, float)):
                out.append(("disk_root.pct", float(v)))
    rx = tx = 0.0
    for n in payload.get("net") or []:
        if isinstance(n, dict):
            rx += float(n.get("rx_bps") or 0)
            tx += float(n.get("tx_bps") or 0)
    out.append(("net.rx_bps", rx))
    out.append(("net.tx_bps", tx))
    gpus = payload.get("gpu") or []
    if gpus:
        temps = [g.get("temp") for g in gpus if isinstance(g, dict) and isinstance(g.get("temp"), (int, float))]
        utils = [g.get("util_pct") for g in gpus if isinstance(g, dict) and isinstance(g.get("util_pct"), (int, float))]
        powers = [g.get("power_w") for g in gpus if isinstance(g, dict) and isinstance(g.get("power_w"), (int, float))]
        if temps:
            out.append(("gpu.temp_max", float(max(temps))))
        if utils:
            out.append(("gpu.util_max", float(max(utils))))
        if powers:
            out.append(("gpu.power_w_total", float(sum(powers))))
    bat = payload.get("battery") or {}
    if isinstance(bat, dict) and bat.get("present"):
        for k in ("pct", "wattage"):
            v = bat.get(k)
            if isinstance(v, (int, float)):
                out.append((f"battery.{k}", float(v)))
    return out
