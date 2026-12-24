from __future__ import annotations

import asyncio
import time

from fleet_metrics import _compare, _latest_sample, extract_metric
from fleet_store import (
    ALERT_EVAL_INTERVAL_SECONDS, HOST_DOWN_AFTER_SECONDS, SAMPLE_RETENTION_RAW_SECONDS, _db,
)


async def retention_loop() -> None:
    while True:
        await asyncio.sleep(3600)
        cutoff = int(time.time()) - SAMPLE_RETENTION_RAW_SECONDS
        try:
            with _db() as conn:
                conn.execute("DELETE FROM fleet_samples WHERE ts < %s", (cutoff,))
                conn.execute(
                    "DELETE FROM fleet_alerts WHERE cleared_at IS NOT NULL AND cleared_at < %s",
                    (int(time.time()) - 30 * 24 * 3600,),
                )
        except Exception as exc:  # noqa: BLE001
            print(f"fleet retention error: {exc}", flush=True)


async def alert_loop() -> None:
    while True:
        try:
            await asyncio.to_thread(evaluate_alerts_once)
        except Exception as exc:  # noqa: BLE001
            print(f"fleet alert eval error: {exc}", flush=True)
        await asyncio.sleep(ALERT_EVAL_INTERVAL_SECONDS)


def evaluate_alerts_once() -> None:
    now = int(time.time())
    with _db() as conn:
        hosts = conn.execute(
            "SELECT id, host_uuid, hostname, display_name, tags, last_seen, enabled FROM fleet_hosts"
        ).fetchall()
        rules = conn.execute(
            "SELECT id, name, host_filter, metric, op, threshold, duration_s, severity, message_tpl FROM fleet_alert_rules WHERE enabled = TRUE"
        ).fetchall()
        active = conn.execute(
            "SELECT id, rule_id, host_id, fired_at, last_value FROM fleet_alerts WHERE cleared_at IS NULL"
        ).fetchall()

        active_by_key = {(a["rule_id"], a["host_id"]): a for a in active}

        for host in hosts:
            if not host["enabled"]:
                continue
            tags = set((host["tags"] or "").split(",")) if host["tags"] else set()
            sample = _latest_sample.get(host["id"]) or {}
            last_seen = host["last_seen"] or 0
            host_down = (last_seen and (now - last_seen) > HOST_DOWN_AFTER_SECONDS) or (not last_seen)

            for rule in rules:
                hf = (rule["host_filter"] or "all").strip()
                if hf != "all":
                    if hf.startswith("tag:"):
                        if hf[4:] not in tags:
                            continue
                    elif hf != host["host_uuid"] and hf != host["hostname"]:
                        continue

                key = (rule["id"], host["id"])
                triggered, value = _rule_triggers(rule, sample, host_down)
                existing = active_by_key.get(key)

                if triggered:
                    if existing:
                        if value is not None:
                            conn.execute(
                                "UPDATE fleet_alerts SET last_value = %s WHERE id = %s",
                                (value, existing["id"]),
                            )
                    else:
                        # host_down has its own delay: HOST_DOWN_AFTER_SECONDS, through last_seen.
                        if rule["duration_s"] and rule["metric"] != "host_down":
                            cutoff = now - int(rule["duration_s"])
                            rows = conn.execute(
                                "SELECT payload FROM fleet_samples WHERE host_id = %s AND ts >= %s ORDER BY ts ASC",
                                (host["id"], cutoff),
                            ).fetchall()
                            if not rows:
                                continue
                            all_over = True
                            for r in rows:
                                v = extract_metric(r["payload"], rule["metric"])
                                if v is None or not _compare(rule["op"], v, float(rule["threshold"] or 0)):
                                    all_over = False
                                    break
                            if not all_over:
                                continue
                        message = _format_alert_message(rule, host, value, host_down)
                        conn.execute(
                            """INSERT INTO fleet_alerts (rule_id, host_id, severity, message, fired_at, last_value)
                               VALUES (%s, %s, %s, %s, %s, %s)""",
                            (rule["id"], host["id"], rule["severity"], message, now, value),
                        )
                else:
                    if existing:
                        conn.execute(
                            "UPDATE fleet_alerts SET cleared_at = %s WHERE id = %s",
                            (now, existing["id"]),
                        )


def _rule_triggers(rule: dict, sample: dict, host_down: bool) -> tuple[bool, float | None]:
    if rule["metric"] == "host_down":
        return host_down, 1.0 if host_down else 0.0
    if host_down:
        return False, None
    value = extract_metric(sample, rule["metric"])
    if value is None:
        return False, None
    if rule["threshold"] is None:
        return False, value
    return _compare(rule["op"], value, float(rule["threshold"])), value


def _format_alert_message(rule: dict, host: dict, value: float | None, host_down: bool) -> str:
    name = host["display_name"] or host["hostname"]
    if rule["message_tpl"]:
        try:
            return rule["message_tpl"].format(host=name, value=value, threshold=rule["threshold"])
        except Exception:  # noqa: BLE001
            pass
    if rule["metric"] == "host_down":
        return f"{name} appears down (no samples in >{HOST_DOWN_AFTER_SECONDS}s)"
    vstr = f"{value:.1f}" if isinstance(value, float) else str(value)
    return f"{name}: {rule['metric']} {rule['op']} {rule['threshold']} (current {vstr})"
