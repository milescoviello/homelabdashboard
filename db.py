import time

import psycopg
from psycopg.rows import dict_row
from settings import DATABASE_URL


def _db_connect():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, autocommit=True, connect_timeout=5)


def _ddl(cur, sql):
    try:
        cur.execute(sql)
    except psycopg.errors.UniqueViolation:
        pass


def _setup_db_schema():
    with _db_connect() as conn, conn.cursor() as cur:
        _ddl(cur,
            """CREATE TABLE IF NOT EXISTS metric_snapshots (
                id BIGSERIAL PRIMARY KEY,
                ts BIGINT NOT NULL, host TEXT NOT NULL, uptime BIGINT NOT NULL,
                cpu_pct DOUBLE PRECISION NOT NULL, mem_pct DOUBLE PRECISION NOT NULL, mem_used BIGINT NOT NULL,
                mem_total BIGINT NOT NULL, disk_pct DOUBLE PRECISION NOT NULL, disk_used BIGINT NOT NULL,
                disk_total BIGINT NOT NULL, net_in BIGINT NOT NULL, net_out BIGINT NOT NULL,
                temp DOUBLE PRECISION, requests BIGINT NOT NULL, cluster_nodes_ready INTEGER NOT NULL,
                cluster_nodes_total INTEGER NOT NULL, cluster_pods INTEGER NOT NULL,
                pve_online INTEGER, pve_total INTEGER, pve_cpu DOUBLE PRECISION, pve_mem_pct DOUBLE PRECISION, pve_avg_temp DOUBLE PRECISION
            )"""
        )
        _ddl(cur,
            """CREATE TABLE IF NOT EXISTS request_events (
                id BIGSERIAL PRIMARY KEY,
                ts BIGINT NOT NULL, method TEXT NOT NULL, path TEXT NOT NULL,
                client_ip TEXT NOT NULL, country_code TEXT, user_agent TEXT
            )"""
        )
        _ddl(cur,
            """CREATE TABLE IF NOT EXISTS guestbook_entries (
                id BIGSERIAL PRIMARY KEY,
                ts BIGINT NOT NULL, name TEXT NOT NULL, message TEXT NOT NULL,
                client_ip TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
                moderated_ts BIGINT, moderated_by TEXT
            )"""
        )
        _ddl(cur,
            """CREATE TABLE IF NOT EXISTS public_incidents (
                id BIGSERIAL PRIMARY KEY,
                type TEXT NOT NULL, target TEXT NOT NULL, target_real TEXT,
                detail TEXT, started_ts BIGINT NOT NULL, ended_ts BIGINT
            )"""
        )
        _ddl(cur, "CREATE INDEX IF NOT EXISTS idx_public_incidents_started ON public_incidents(started_ts)")
        _ddl(cur, "CREATE INDEX IF NOT EXISTS idx_metric_snapshots_ts ON metric_snapshots(ts)")
        _ddl(cur, "CREATE INDEX IF NOT EXISTS idx_request_events_ts ON request_events(ts)")
        _ddl(cur, "CREATE INDEX IF NOT EXISTS idx_guestbook_entries_ts ON guestbook_entries(ts)")
        _ddl(cur, "CREATE INDEX IF NOT EXISTS idx_guestbook_entries_status ON guestbook_entries(status, ts)")


def _init_db(deadline_seconds: float = 60) -> bool:
    """Set up the schema. Returns True on success, False if the DB is not
    reachable in time.

    Deliberately does NOT raise. Raising here failed FastAPI's lifespan and
    exited the container, so a brief DNS or Postgres hiccup turned into a
    restart loop -- the monitoring service became the first casualty of the
    outage it exists to report. Startup now continues and _db_retry_loop keeps
    trying in the background; DB-backed endpoints degrade until it connects.
    """
    deadline = time.time() + deadline_seconds
    last_exc = None
    while time.time() < deadline:
        try:
            _setup_db_schema()
            return True
        except Exception as exc:
            last_exc = exc
            print(f"DB init waiting ({exc})", flush=True)
            time.sleep(2)
    print(f"DB unreachable, starting without it: {last_exc}", flush=True)
    return False


def _db_total_requests() -> int:
    with _db_connect() as conn:
        row = conn.execute("SELECT COUNT(*) AS total FROM request_events").fetchone()
        return int(row["total"] if row else 0)


def _db_insert_snapshot(snapshot: dict):
    pve_total = snapshot.get("pve", {}).get("total", {})
    cluster = snapshot.get("cluster", {})
    with _db_connect() as conn:
        conn.execute(
            """
            INSERT INTO metric_snapshots (
                ts, host, uptime, cpu_pct, mem_pct, mem_used, mem_total,
                disk_pct, disk_used, disk_total, net_in, net_out, temp,
                requests, cluster_nodes_ready, cluster_nodes_total, cluster_pods,
                pve_online, pve_total, pve_cpu, pve_mem_pct, pve_avg_temp
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                snapshot["ts"],
                snapshot["host"],
                snapshot["uptime"],
                snapshot["cpu"]["pct"],
                snapshot["mem"]["pct"],
                snapshot["mem"]["used"],
                snapshot["mem"]["total"],
                snapshot["disk"]["pct"],
                snapshot["disk"]["used"],
                snapshot["disk"]["total"],
                snapshot["net"]["in"],
                snapshot["net"]["out"],
                snapshot["temp"],
                snapshot["requests"],
                cluster.get("nodes_ready", 0),
                cluster.get("nodes_total", 0),
                cluster.get("pods", 0),
                pve_total.get("online"),
                pve_total.get("total"),
                pve_total.get("cpu"),
                pve_total.get("mem_pct"),
                pve_total.get("avg_temp"),
            ),
        )
