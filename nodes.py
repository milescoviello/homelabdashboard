import asyncio
import os
import platform
import socket
import time

import httpx
import psutil

from settings import K8S_NODE_NAME

try:
    from kubernetes import client as k8s, config as k8s_cfg

    k8s_cfg.load_incluster_config()
    _v1 = k8s.CoreV1Api()
    K8S = True
except Exception:
    K8S = False


def _cpu_temp():
    try:
        temps = psutil.sensors_temperatures()
        for key in ("coretemp", "k10temp", "cpu_thermal", "acpitz"):
            if key in temps and temps[key]:
                return round(max(item.current for item in temps[key]), 1)
    except Exception:
        pass
    for index in range(8):
        try:
            with open(f"/sys/class/thermal/thermal_zone{index}/temp") as handle:
                return round(int(handle.read().strip()) / 1000, 1)
        except Exception:
            continue
    return None


_host_specs_cache: dict | None = None


def _host_specs() -> dict:
    """Static hardware/OS specs for this host (cached; effectively immutable)."""
    global _host_specs_cache
    if _host_specs_cache is not None:
        return _host_specs_cache
    model = None
    try:
        with open("/proc/cpuinfo") as handle:
            for line in handle:
                if line.startswith("model name"):
                    model = line.split(":", 1)[1].strip()
                    break
    except Exception:
        pass
    freq = None
    try:
        info = psutil.cpu_freq()
        if info:
            freq = round(info.max or info.current) or None
    except Exception:
        pass
    _host_specs_cache = {
        "cpu_model": model,
        "cores_phys": psutil.cpu_count(logical=False),
        "cores_logical": psutil.cpu_count(),
        "cpu_mhz": freq,
        "kernel": platform.release(),
    }
    return _host_specs_cache


def _k8s_stats():
    if not K8S:
        return {"nodes_ready": 0, "nodes_total": 0, "pods": 0, "nodes": []}
    try:
        k8s_nodes = _v1.list_node()
        node_list = []
        for node in k8s_nodes.items:
            ready = any(
                c.type == "Ready" and c.status == "True"
                for c in (node.status.conditions or [])
            )
            internal_ip = next(
                (a.address for a in (node.status.addresses or []) if a.type == "InternalIP"),
                None,
            )
            node_list.append({"name": node.metadata.name, "ready": ready, "internal_ip": internal_ip})
        total = len(node_list)
        ready_count = sum(1 for n in node_list if n["ready"])
    except Exception:
        total = ready_count = 0
        node_list = []
    try:
        running = sum(1 for pod in _v1.list_pod_for_all_namespaces().items if pod.status.phase == "Running")
    except Exception:
        running = 0
    return {"nodes_ready": ready_count, "nodes_total": total, "pods": running, "nodes": node_list}


_net_state: dict = {"loop": [None, 0.0], "api": [None, 0.0]}


def _local_host_metrics(state_key: str = "loop") -> dict:
    per_core = psutil.cpu_percent(interval=0.2, percpu=True)
    cpu = round(sum(per_core) / len(per_core), 1) if per_core else psutil.cpu_percent()
    try:
        load = [round(x, 2) for x in psutil.getloadavg()]
    except Exception:
        load = None
    mem = psutil.virtual_memory()
    disk = psutil.disk_usage("/")
    net = psutil.net_io_counters()
    now = time.time()
    net_in = net_out = 0.0
    prev, prev_time = _net_state[state_key]
    if prev and prev_time:
        delta = now - prev_time
        if delta > 0:
            net_in = (net.bytes_recv - prev.bytes_recv) / delta
            net_out = (net.bytes_sent - prev.bytes_sent) / delta
    _net_state[state_key] = [net, now]
    return {
        "ts": int(now),
        "host": socket.gethostname(),
        "k8s_node": K8S_NODE_NAME,
        "uptime": int(now - psutil.boot_time()),
        "cpu_pct": round(cpu, 1),
        "cpu_per_core": [round(c, 1) for c in per_core],
        "load": load,
        "specs": _host_specs(),
        "mem_pct": round(mem.percent, 1),
        "mem_used": mem.used,
        "mem_total": mem.total,
        "disk_pct": round(disk.percent, 1),
        "disk_used": disk.used,
        "disk_total": disk.total,
        "net_in": int(net_in),
        "net_out": int(net_out),
        "temp": _cpu_temp(),
    }


def _list_peer_pods() -> list[dict]:
    if not K8S:
        return []
    try:
        pods = _v1.list_namespaced_pod(
            namespace=os.getenv("POD_NAMESPACE", "default"),
            label_selector="app=homelab-stats",
        )
    except Exception:
        return []
    out = []
    for p in pods.items:
        ip = getattr(p.status, "pod_ip", None)
        node = getattr(p.spec, "node_name", None)
        ready = any(
            (cs.ready and cs.name == "homelab-stats") for cs in (p.status.container_statuses or [])
        )
        if ip and node and ready and node != K8S_NODE_NAME:
            out.append({"node": node, "ip": ip})
    return out


_peer_metrics_cache: dict[str, tuple[float, dict]] = {}
PEER_CACHE_TTL = 20.0


async def _fetch_peer_metrics(peer: dict) -> tuple[str, dict | None]:
    url = f"http://{peer['ip']}:8080/api/host"
    for attempt in (1, 2):
        try:
            async with httpx.AsyncClient(timeout=4.0) as cx:
                r = await cx.get(url)
                if r.status_code == 200:
                    return peer["node"], r.json()
        except Exception:
            if attempt == 2:
                break
    return peer["node"], None


async def _collect_peer_metrics() -> dict:
    peers = await asyncio.get_running_loop().run_in_executor(None, _list_peer_pods)
    if not peers:
        return {}
    results = await asyncio.gather(*(_fetch_peer_metrics(p) for p in peers))
    out: dict = {}
    now = time.time()
    for node, data in results:
        if data:
            _peer_metrics_cache[node] = (now, data)
            out[node] = data
        else:
            cached = _peer_metrics_cache.get(node)
            if cached and now - cached[0] <= PEER_CACHE_TTL:
                out[node] = cached[1]
    return out
