import time
from datetime import datetime

from db import _db_connect
from guestbook import _db_guestbook_counts
from settings import HISTORY_WINDOWS
from site_content import _site_changelog, _site_photos


def _snapshot_point_from_live(snapshot: dict) -> dict:
    pve_total = snapshot.get("pve", {}).get("total", {})
    return {
        "ts": snapshot["ts"],
        "cpu_pct": snapshot["cpu"]["pct"],
        "mem_pct": snapshot["mem"]["pct"],
        "disk_pct": snapshot["disk"]["pct"],
        "temp": snapshot["temp"],
        "net_in": snapshot["net"]["in"],
        "net_out": snapshot["net"]["out"],
        "cluster_pods": snapshot["cluster"]["pods"],
        "requests": snapshot["requests"],
        "pve_cpu": pve_total.get("cpu"),
        "pve_mem_pct": pve_total.get("mem_pct"),
    }


def _db_history_points(window: str, live: dict) -> dict:
    cfg = HISTORY_WINDOWS.get(window, HISTORY_WINDOWS["day"])
    cutoff = int(time.time()) - cfg["seconds"]
    bucket = cfg["bucket"]
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT
                ((ts / %s)::bigint) * %s AS bucket_ts,
                ROUND(AVG(cpu_pct)::numeric, 1)::float AS cpu_pct,
                ROUND(AVG(mem_pct)::numeric, 1)::float AS mem_pct,
                ROUND(AVG(disk_pct)::numeric, 1)::float AS disk_pct,
                ROUND(AVG(COALESCE(temp, pve_avg_temp))::numeric, 1)::float AS temp,
                ROUND(AVG(net_in)::numeric, 0)::bigint AS net_in,
                ROUND(AVG(net_out)::numeric, 0)::bigint AS net_out,
                ROUND(AVG(cluster_pods)::numeric, 1)::float AS cluster_pods,
                MAX(requests) AS requests,
                ROUND(AVG(pve_cpu)::numeric, 1)::float AS pve_cpu,
                ROUND(AVG(pve_mem_pct)::numeric, 1)::float AS pve_mem_pct
            FROM metric_snapshots
            WHERE ts >= %s
            GROUP BY bucket_ts
            ORDER BY bucket_ts
            """,
            (bucket, bucket, cutoff),
        ).fetchall()

    points = [
        {
            "ts": row["bucket_ts"],
            "cpu_pct": row["cpu_pct"],
            "mem_pct": row["mem_pct"],
            "disk_pct": row["disk_pct"],
            "temp": row["temp"],
            "net_in": row["net_in"],
            "net_out": row["net_out"],
            "cluster_pods": row["cluster_pods"],
            "requests": row["requests"],
            "pve_cpu": row["pve_cpu"],
            "pve_mem_pct": row["pve_mem_pct"],
        }
        for row in rows
    ]

    if not points and live:
        points = [_snapshot_point_from_live(live)]

    return {"window": window, "bucket_seconds": bucket, "points": points}


def _hall_of_fame_entry(label: str, value, unit: str, stamp: int | None, detail: str | None = None) -> dict:
    return {"label": label, "value": value, "unit": unit, "ts": stamp, "detail": detail}


def _shift_months(dt: datetime, months: int) -> datetime:
    year = dt.year + (dt.month - 1 + months) // 12
    month = (dt.month - 1 + months) % 12 + 1
    return dt.replace(year=year, month=month, day=1)


def _db_request_rate() -> list[dict]:
    now = int(time.time())
    bucket = 3600
    cutoff = now - 24 * 3600
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT ((ts / %s)::bigint) * %s AS bucket_ts, COUNT(*) AS hits
            FROM request_events
            WHERE ts >= %s
            GROUP BY bucket_ts
            ORDER BY bucket_ts
            """,
            (bucket, bucket, cutoff),
        ).fetchall()
    hits_by_bucket = {row["bucket_ts"]: row["hits"] for row in rows}
    start = cutoff - (cutoff % bucket)
    return [{"ts": ts, "hits": int(hits_by_bucket.get(ts, 0))} for ts in range(start, now + 1, bucket)]


def _db_visitor_countries(limit: int = 12) -> dict:
    with _db_connect() as conn:
        total_row = conn.execute(
            "SELECT COUNT(*) AS total FROM request_events WHERE country_code IS NOT NULL AND country_code != ''"
        ).fetchone()
        rows = conn.execute(
            """
            SELECT country_code, COUNT(*) AS hits
            FROM request_events
            WHERE country_code IS NOT NULL AND country_code != ''
            GROUP BY country_code
            ORDER BY hits DESC, country_code ASC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
        distinct_row = conn.execute(
            "SELECT COUNT(DISTINCT country_code) AS total FROM request_events WHERE country_code IS NOT NULL AND country_code != ''"
        ).fetchone()
    total = int(total_row["total"] if total_row else 0)
    return {
        "total_hits": total,
        "distinct_countries": int(distinct_row["total"] if distinct_row else 0),
        "countries": [
            {
                "country_code": row["country_code"],
                "hits": int(row["hits"]),
                "share": round(int(row["hits"]) / max(total, 1) * 100, 1),
            }
            for row in rows
        ],
    }


def _db_history_summary() -> dict:
    with _db_connect() as conn:
        peak_temp = conn.execute(
            "SELECT ts, temp FROM metric_snapshots WHERE temp IS NOT NULL ORDER BY temp DESC, ts DESC LIMIT 1"
        ).fetchone()
        temp_bounds = conn.execute(
            "SELECT MIN(temp) AS low, MAX(temp) AS high FROM metric_snapshots WHERE temp IS NOT NULL"
        ).fetchone()
        peak_cpu = conn.execute(
            "SELECT ts, cpu_pct FROM metric_snapshots ORDER BY cpu_pct DESC, ts DESC LIMIT 1"
        ).fetchone()
        peak_pods = conn.execute(
            "SELECT ts, cluster_pods FROM metric_snapshots ORDER BY cluster_pods DESC, ts DESC LIMIT 1"
        ).fetchone()
        longest_uptime = conn.execute(
            "SELECT ts, uptime FROM metric_snapshots ORDER BY uptime DESC, ts DESC LIMIT 1"
        ).fetchone()
        busiest_day = conn.execute(
            """
            SELECT
                to_char(to_timestamp(ts), 'YYYY-MM-DD') AS day,
                COUNT(*) AS hits
            FROM request_events
            GROUP BY day
            ORDER BY hits DESC, day DESC
            LIMIT 1
            """
        ).fetchone()
        monthly_counts = conn.execute(
            """
            SELECT
                to_char(to_timestamp(ts), 'YYYY-MM') AS month,
                COUNT(*) AS hits
            FROM request_events
            GROUP BY month
            ORDER BY month
            """
        ).fetchall()
        stats = conn.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM metric_snapshots) AS snapshots,
                (SELECT COUNT(*) FROM request_events) AS requests
            """
        ).fetchone()

    month_map = {row["month"]: row["hits"] for row in monthly_counts}
    now = datetime.now().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    monthly_deltas = []
    for offset in range(11, -1, -1):
        current = _shift_months(now, -offset)
        previous = current.replace(year=current.year - 1)
        current_key = current.strftime("%Y-%m")
        previous_key = previous.strftime("%Y-%m")
        current_hits = int(month_map.get(current_key, 0))
        previous_hits = int(month_map.get(previous_key, 0))
        monthly_deltas.append(
            {
                "month": current_key,
                "label": current.strftime("%b %Y"),
                "hits": current_hits,
                "previous_hits": previous_hits,
                "delta": current_hits - previous_hits,
            }
        )

    hall = []
    if peak_temp:
        hall.append(_hall_of_fame_entry("Peak host temp", peak_temp["temp"], "C", peak_temp["ts"]))
    if temp_bounds and temp_bounds["low"] is not None and temp_bounds["high"] is not None:
        hall.append(
            _hall_of_fame_entry(
                "Temp range",
                round(temp_bounds["high"] - temp_bounds["low"], 1),
                "C",
                None,
                f"{temp_bounds['low']:.1f} C to {temp_bounds['high']:.1f} C",
            )
        )
    if peak_cpu:
        hall.append(_hall_of_fame_entry("CPU spike", peak_cpu["cpu_pct"], "%", peak_cpu["ts"]))
    if peak_pods:
        hall.append(_hall_of_fame_entry("Most running pods", peak_pods["cluster_pods"], "pods", peak_pods["ts"]))
    if longest_uptime:
        hall.append(_hall_of_fame_entry("Longest uptime", longest_uptime["uptime"], "seconds", longest_uptime["ts"]))
    if busiest_day:
        hall.append(_hall_of_fame_entry("Busiest day", busiest_day["hits"], "hits", None, busiest_day["day"]))

    return {
        "hall_of_fame": hall,
        "monthly_deltas": monthly_deltas,
        "totals": {
            "snapshots": int(stats["snapshots"] if stats else 0),
            "requests": int(stats["requests"] if stats else 0),
        },
        "visitor_geography": _db_visitor_countries(),
        "request_rate": _db_request_rate(),
        "guestbook": _db_guestbook_counts(),
        "changelog": _site_changelog(),
        "photos": _site_photos(),
    }
