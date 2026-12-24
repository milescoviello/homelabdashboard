from __future__ import annotations

import os
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

BASE_DIR = Path(__file__).resolve().parent
DATABASE_URL = os.environ["DATABASE_URL"]

AGENT_VERSION_SUPPORTED = "0.1.x"
SAMPLE_RETENTION_RAW_SECONDS = int(os.getenv("FLEET_SAMPLE_RETENTION_RAW", str(7 * 24 * 3600)))
SAMPLE_RETENTION_ROLLUP_SECONDS = int(os.getenv("FLEET_SAMPLE_RETENTION_ROLLUP", str(90 * 24 * 3600)))
ALERT_EVAL_INTERVAL_SECONDS = int(os.getenv("FLEET_ALERT_EVAL_INTERVAL", "30"))
HOST_DOWN_AFTER_SECONDS = int(os.getenv("FLEET_HOST_DOWN_AFTER", "120"))


def _db():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row, autocommit=True, connect_timeout=5)


def _ddl(cur, sql: str) -> None:
    with suppress(psycopg.errors.DuplicateObject, psycopg.errors.UniqueViolation):
        cur.execute(sql)


SCHEMA_STATEMENTS = [
    """CREATE TABLE IF NOT EXISTS fleet_hosts (
        id              BIGSERIAL PRIMARY KEY,
        host_uuid       TEXT UNIQUE NOT NULL,
        hostname        TEXT NOT NULL,
        display_name    TEXT,
        ip              TEXT,
        tailscale_ip    TEXT,
        os              TEXT,
        distro          TEXT,
        kernel          TEXT,
        arch            TEXT,
        agent_version   TEXT,
        tags            TEXT,
        location_tag    TEXT,
        lat             DOUBLE PRECISION,
        lon             DOUBLE PRECISION,
        floorplan_id    BIGINT,
        floorplan_x     DOUBLE PRECISION,
        floorplan_y     DOUBLE PRECISION,
        topology_group  TEXT,
        notes           TEXT,
        registered_at   BIGINT NOT NULL,
        last_seen       BIGINT,
        enabled         BOOLEAN NOT NULL DEFAULT TRUE
    )""",
    """CREATE TABLE IF NOT EXISTS fleet_api_keys (
        id          BIGSERIAL PRIMARY KEY,
        host_id     BIGINT REFERENCES fleet_hosts(id) ON DELETE CASCADE,
        key_hash    TEXT UNIQUE NOT NULL,
        kind        TEXT NOT NULL,
        label       TEXT,
        created_at  BIGINT NOT NULL,
        last_used   BIGINT
    )""",
    """CREATE TABLE IF NOT EXISTS fleet_samples (
        id       BIGSERIAL PRIMARY KEY,
        host_id  BIGINT NOT NULL REFERENCES fleet_hosts(id) ON DELETE CASCADE,
        ts       BIGINT NOT NULL,
        payload  JSONB NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_fleet_samples_host_ts ON fleet_samples (host_id, ts DESC)",
    "CREATE INDEX IF NOT EXISTS idx_fleet_samples_ts ON fleet_samples (ts)",
    """CREATE TABLE IF NOT EXISTS fleet_rollups (
        host_id   BIGINT NOT NULL REFERENCES fleet_hosts(id) ON DELETE CASCADE,
        bucket_s  INTEGER NOT NULL,
        ts        BIGINT NOT NULL,
        metrics   JSONB NOT NULL,
        PRIMARY KEY (host_id, bucket_s, ts)
    )""",
    """CREATE TABLE IF NOT EXISTS fleet_alert_rules (
        id          BIGSERIAL PRIMARY KEY,
        name        TEXT NOT NULL,
        host_filter TEXT NOT NULL DEFAULT 'all',
        metric      TEXT NOT NULL,
        op          TEXT NOT NULL,
        threshold   DOUBLE PRECISION,
        duration_s  INTEGER NOT NULL DEFAULT 60,
        severity    TEXT NOT NULL DEFAULT 'warning',
        message_tpl TEXT,
        enabled     BOOLEAN NOT NULL DEFAULT TRUE,
        created_at  BIGINT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS fleet_alerts (
        id          BIGSERIAL PRIMARY KEY,
        rule_id     BIGINT REFERENCES fleet_alert_rules(id) ON DELETE SET NULL,
        host_id     BIGINT REFERENCES fleet_hosts(id) ON DELETE SET NULL,
        severity    TEXT NOT NULL,
        message     TEXT NOT NULL,
        fired_at    BIGINT NOT NULL,
        cleared_at  BIGINT,
        last_value  DOUBLE PRECISION
    )""",
    "CREATE INDEX IF NOT EXISTS idx_fleet_alerts_active ON fleet_alerts (fired_at DESC) WHERE cleared_at IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_fleet_alerts_fired ON fleet_alerts (fired_at DESC)",
    """CREATE TABLE IF NOT EXISTS fleet_floorplans (
        id          BIGSERIAL PRIMARY KEY,
        name        TEXT NOT NULL,
        image_path  TEXT,
        width       INTEGER NOT NULL DEFAULT 1000,
        height      INTEGER NOT NULL DEFAULT 600,
        is_default  BOOLEAN NOT NULL DEFAULT FALSE,
        created_at  BIGINT NOT NULL
    )""",
    """ALTER TABLE fleet_floorplans
        ADD COLUMN IF NOT EXISTS image BYTEA,
        ADD COLUMN IF NOT EXISTS image_type TEXT,
        ADD COLUMN IF NOT EXISTS image_updated_at BIGINT""",
    """CREATE TABLE IF NOT EXISTS fleet_topology_edges (
        id        BIGSERIAL PRIMARY KEY,
        a_host_id BIGINT NOT NULL REFERENCES fleet_hosts(id) ON DELETE CASCADE,
        b_host_id BIGINT NOT NULL REFERENCES fleet_hosts(id) ON DELETE CASCADE,
        kind      TEXT NOT NULL,
        label     TEXT
    )""",
]

_DEFAULT_RULES: list[dict[str, Any]] = [
    {"name": "Host down", "host_filter": "all", "metric": "host_down", "op": "gt", "threshold": 0, "duration_s": 0, "severity": "critical"},
    {"name": "CPU > 90%", "host_filter": "all", "metric": "cpu.pct", "op": "gt", "threshold": 90, "duration_s": 300, "severity": "warning"},
    {"name": "Memory > 90%", "host_filter": "all", "metric": "mem.pct", "op": "gt", "threshold": 90, "duration_s": 300, "severity": "warning"},
    {"name": "Disk > 85% on /", "host_filter": "all", "metric": "disk_root.pct", "op": "gt", "threshold": 85, "duration_s": 300, "severity": "warning"},
    {"name": "CPU temp > 90C", "host_filter": "all", "metric": "cpu.temp", "op": "gt", "threshold": 90, "duration_s": 60, "severity": "critical"},
    {"name": "GPU temp > 90C", "host_filter": "all", "metric": "gpu.temp_max", "op": "gt", "threshold": 90, "duration_s": 60, "severity": "warning"},
    {"name": "ZFS pool degraded", "host_filter": "all", "metric": "zfs.degraded", "op": "gt", "threshold": 0, "duration_s": 60, "severity": "critical"},
    {"name": "Battery low", "host_filter": "all", "metric": "battery.pct_on_battery", "op": "lt", "threshold": 15, "duration_s": 60, "severity": "warning"},
]


def setup_schema() -> None:
    deadline = time.time() + 60
    last_exc: Exception | None = None
    while time.time() < deadline:
        try:
            with _db() as conn, conn.cursor() as cur:
                for stmt in SCHEMA_STATEMENTS:
                    _ddl(cur, stmt)
                row = cur.execute("SELECT COUNT(*) AS n FROM fleet_alert_rules").fetchone()
                if row and row["n"] == 0:
                    now = int(time.time())
                    for r in _DEFAULT_RULES:
                        cur.execute(
                            """INSERT INTO fleet_alert_rules
                               (name, host_filter, metric, op, threshold, duration_s, severity, enabled, created_at)
                               VALUES (%s, %s, %s, %s, %s, %s, %s, TRUE, %s)""",
                            (r["name"], r["host_filter"], r["metric"], r["op"],
                             r["threshold"], r["duration_s"], r["severity"], now),
                        )
            return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"fleet DB init waiting ({exc})", flush=True)
            time.sleep(2)
    raise RuntimeError(f"fleet DB init failed: {last_exc}")
