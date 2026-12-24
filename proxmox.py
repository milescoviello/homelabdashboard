import asyncio
import os
import time

import httpx

from settings import PVE_HDR, PVE_IPS, PVE_SSH_KEY_FILE, PVE_SSH_USER, PVE_TIMEOUT, PVE_TOKEN

_pve_vm_ip_map: dict = {}
_pve_vm_ip_map_ts: float = 0.0
PVE_VM_IP_CACHE_SECONDS = 300
_pve_node_ip_map: dict = {}
_pve_node_ip_map_ts: float = 0.0
PVE_NODE_IP_CACHE_SECONDS = 300
_pve_specs_map: dict = {}
_pve_specs_map_ts: float = 0.0
PVE_SPECS_CACHE_SECONDS = 900
_pve_ssh_temp_cache: dict = {}
PVE_SSH_TEMP_CACHE_SECONDS = 30


async def _pve_node_temp_ssh(host: str) -> float | None:
    now = time.time()
    cached = _pve_ssh_temp_cache.get(host)
    if cached is not None and now - cached[1] < PVE_SSH_TEMP_CACHE_SECONDS:
        return cached[0]
    if not os.path.isfile(PVE_SSH_KEY_FILE):
        return None
    result = None
    try:
        # The command is enforced server-side by the key's command= option; "temps" is just a label.
        proc = await asyncio.create_subprocess_exec(
            "ssh",
            "-i", PVE_SSH_KEY_FILE,
            "-o", "IdentitiesOnly=yes",
            "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "LogLevel=ERROR",
            "-o", "ConnectTimeout=4",
            f"{PVE_SSH_USER}@{host}",
            "temps",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=6)
        values = []
        for line in stdout.decode().splitlines():
            line = line.strip()
            if line.isdigit():
                c = int(line) / 1000.0
                if 30.0 <= c <= 110.0:
                    values.append(c)
        result = round(max(values), 1) if values else None
    except Exception:
        pass
    _pve_ssh_temp_cache[host] = (result, now)
    return result


async def _pve_node_temp(client: httpx.AsyncClient, base: str, name: str, host_ip: str | None = None):
    try:
        response = await client.get(f"{base}/api2/json/nodes/{name}/status", headers=PVE_HDR)
        if response.status_code == 200:
            state = response.json().get("data", {}).get("thermalstate")
            if state:
                import re
                match = re.search(r"[\d.]+", str(state))
                if match:
                    return float(match.group())
    except Exception:
        pass
    if host_ip:
        return await _pve_node_temp_ssh(host_ip)
    return None


async def _pve_build_vm_name_map(client: httpx.AsyncClient, base: str, raw_nodes: list) -> dict:
    """Returns {vm_name_lower: pve_host_name} for all running VMs."""
    mapping: dict = {}
    for node in raw_nodes:
        node_name = node["node"]
        try:
            resp = await client.get(f"{base}/api2/json/nodes/{node_name}/qemu", headers=PVE_HDR)
            if resp.status_code != 200:
                continue
            for vm in resp.json().get("data", []):
                if vm.get("status") == "running" and vm.get("name"):
                    mapping[vm["name"].lower()] = node_name
        except Exception:
            continue
    return mapping


async def _pve_stats():
    global _pve_vm_ip_map, _pve_vm_ip_map_ts, _pve_node_ip_map, _pve_node_ip_map_ts
    global _pve_specs_map, _pve_specs_map_ts

    if not PVE_TOKEN or not PVE_IPS:
        return {"nodes": [], "total": {}, "configured": False, "vm_ip_map": {}}

    for ip in PVE_IPS:
        base = f"https://{ip}:8006"
        try:
            async with httpx.AsyncClient(verify=False, timeout=PVE_TIMEOUT) as client:
                response = await client.get(f"{base}/api2/json/nodes", headers=PVE_HDR)
                if response.status_code != 200:
                    continue
                raw_nodes = response.json().get("data", [])

                now = time.time()
                if not _pve_node_ip_map or now - _pve_node_ip_map_ts > PVE_NODE_IP_CACHE_SECONDS:
                    try:
                        cs = await client.get(f"{base}/api2/json/cluster/status", headers=PVE_HDR)
                        if cs.status_code == 200:
                            _pve_node_ip_map = {
                                e["name"]: e["ip"]
                                for e in cs.json().get("data", [])
                                if e.get("type") == "node" and e.get("ip")
                            }
                            _pve_node_ip_map_ts = now
                    except Exception:
                        pass

                if not _pve_specs_map or now - _pve_specs_map_ts > PVE_SPECS_CACHE_SECONDS:
                    specs: dict = {}
                    for node in raw_nodes:
                        try:
                            st = await client.get(
                                f"{base}/api2/json/nodes/{node['node']}/status", headers=PVE_HDR
                            )
                            if st.status_code == 200:
                                ci = st.json().get("data", {}).get("cpuinfo", {})
                                specs[node["node"]] = {
                                    "cpu_model": ci.get("model"),
                                    "cores_logical": ci.get("cpus"),
                                }
                        except Exception:
                            pass
                    if specs:
                        _pve_specs_map = specs
                        _pve_specs_map_ts = now

                temps = await asyncio.gather(*[
                    _pve_node_temp(client, base, node["node"], _pve_node_ip_map.get(node["node"]))
                    for node in raw_nodes
                ])

                now = time.time()
                if now - _pve_vm_ip_map_ts > PVE_VM_IP_CACHE_SECONDS:
                    _pve_vm_ip_map = await _pve_build_vm_name_map(client, base, raw_nodes)
                    _pve_vm_ip_map_ts = now

                nodes = []
                for node, temp in zip(raw_nodes, temps):
                    maxmem = max(node.get("maxmem", 1), 1)
                    maxdisk = max(node.get("maxdisk", 0), 0)
                    disk_used = node.get("disk", 0)
                    nodes.append(
                        {
                            "name": node["node"],
                            "status": node.get("status", "unknown"),
                            "cpu": round(node.get("cpu", 0) * 100, 1),
                            "cores": node.get("maxcpu"),
                            "mem_pct": round(node.get("mem", 0) / maxmem * 100, 1),
                            "mem_used": node.get("mem", 0),
                            "mem_total": maxmem,
                            "disk_used": disk_used,
                            "disk_total": maxdisk,
                            "disk_pct": round(disk_used / maxdisk * 100, 1) if maxdisk else None,
                            "uptime": node.get("uptime", 0),
                            "temp": temp,
                            "specs": _pve_specs_map.get(node["node"]),
                        }
                    )
                nodes.sort(key=lambda item: item["name"])

                online = [node for node in nodes if node["status"] == "online"]
                total_cpu = round(sum(node["cpu"] for node in online) / max(len(online), 1), 1) if online else 0
                total_mem_used = sum(node["mem_used"] for node in online)
                total_mem_total = sum(node["mem_total"] for node in online)
                total_mem_pct = round(total_mem_used / max(total_mem_total, 1) * 100, 1)
                total_disk_used = sum(node["disk_used"] for node in online)
                total_disk_total = sum(node["disk_total"] for node in online)
                known_temps = [node["temp"] for node in online if node["temp"] is not None]

                return {
                    "nodes": nodes,
                    "total": {
                        "online": len(online),
                        "total": len(nodes),
                        "cpu": total_cpu,
                        "mem_pct": total_mem_pct,
                        "mem_used": total_mem_used,
                        "mem_total": total_mem_total,
                        "disk_used": total_disk_used,
                        "disk_total": total_disk_total,
                        "disk_pct": round(total_disk_used / max(total_disk_total, 1) * 100, 1) if total_disk_total else None,
                        "avg_temp": round(sum(known_temps) / len(known_temps), 1) if known_temps else None,
                    },
                    "configured": True,
                    "vm_ip_map": _pve_vm_ip_map,
                }
        except Exception:
            continue
    return {
        "nodes": [],
        "total": {},
        "configured": bool(PVE_TOKEN and PVE_IPS),
        "vm_ip_map": _pve_vm_ip_map,
    }
