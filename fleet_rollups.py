"""5-minute and 1-hour rollups of the raw samples, and the history read from them.

A rollup keeps each metric's sum and count, so an hour built from 5-minute rollups has the same mean as one
built from the samples.
"""

import asyncio
import time

from psycopg.types.json import Jsonb

from fleet_series import Totals, add_rollup, add_sample, means
from fleet_store import SAMPLE_RETENTION_RAW_SECONDS, SAMPLE_RETENTION_ROLLUP_SECONDS, _db

FIVE_MINUTES = 300
HOUR = 3600
ROLLUP_INTERVAL_SECONDS = 300
LATE_SAMPLE_SECONDS = 600
READ_CHUNK_SECONDS = 6 * HOUR
ADVISORY_LOCK = 7_301_412

HISTORY_WINDOWS = {
    "hour": {"seconds": HOUR, "bucket": 30, "source": None},
    "day": {"seconds": 24 * HOUR, "bucket": FIVE_MINUTES, "source": FIVE_MINUTES},
    "week": {"seconds": 7 * 24 * HOUR, "bucket": HOUR, "source": HOUR},
    "month": {"seconds": 30 * 24 * HOUR, "bucket": HOUR, "source": HOUR},
    "quarter": {"seconds": 90 * 24 * HOUR, "bucket": 6 * HOUR, "source": HOUR},
}


async def rollup_loop() -> None:
    while True:
        try:
            await asyncio.to_thread(roll_up_once, int(time.time()))
        except Exception as exc:  # noqa: BLE001
            print(f"fleet rollup error: {exc}", flush=True)
        await asyncio.sleep(ROLLUP_INTERVAL_SECONDS)


def roll_up_once(now: int) -> int:
    """Returns how many rollups were written; 0 when another server is already rolling up."""
    with _db() as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(%s) AS got", (ADVISORY_LOCK,)).fetchone()["got"]:
            return 0
        hosts = [r["id"] for r in conn.execute("SELECT id FROM fleet_hosts").fetchall()]
        written = sum(_roll_up_samples(conn, h, now) + _roll_up_hours(conn, h, now) for h in hosts)
        for bucket, keep in ((FIVE_MINUTES, SAMPLE_RETENTION_RAW_SECONDS), (HOUR, SAMPLE_RETENTION_ROLLUP_SECONDS)):
            conn.execute("DELETE FROM fleet_rollups WHERE bucket_s = %s AND ts < %s", (bucket, now - keep))
        return written


def _start(conn, host_id: int, bucket: int, oldest_sql: str) -> int | None:
    done = rolled_until(conn, host_id, bucket)
    if done:
        return done - max(bucket, LATE_SAMPLE_SECONDS)
    oldest = conn.execute(oldest_sql, (host_id,)).fetchone()["ts"]
    return None if oldest is None else oldest - oldest % bucket


def _roll_up_samples(conn, host_id: int, now: int) -> int:
    end = now - now % FIVE_MINUTES
    start = _start(conn, host_id, FIVE_MINUTES, "SELECT MIN(ts) AS ts FROM fleet_samples WHERE host_id = %s")
    written = 0
    while start is not None and start < end:
        stop = min(start + READ_CHUNK_SECONDS, end)
        totals: Totals = {}
        for row in conn.execute("SELECT ts, payload FROM fleet_samples WHERE host_id = %s AND ts >= %s AND ts < %s",
                                (host_id, start, stop)):
            add_sample(totals, row["ts"], FIVE_MINUTES, row["payload"])
        written += _save(conn, host_id, FIVE_MINUTES, totals)
        start = stop
    return written


def _roll_up_hours(conn, host_id: int, now: int) -> int:
    end = now - now % HOUR
    start = _start(conn, host_id, HOUR, "SELECT MIN(ts) AS ts FROM fleet_rollups WHERE host_id = %s AND bucket_s = 300")
    if start is None or start >= end:
        return 0
    totals: Totals = {}
    for row in conn.execute("SELECT ts, metrics FROM fleet_rollups WHERE host_id = %s AND bucket_s = %s AND ts >= %s AND ts < %s",
                            (host_id, FIVE_MINUTES, start, end)):
        add_rollup(totals, row["ts"], HOUR, row["metrics"])
    return _save(conn, host_id, HOUR, totals)


def _save(conn, host_id: int, bucket: int, totals: Totals) -> int:
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO fleet_rollups (host_id, bucket_s, ts, metrics) VALUES (%s, %s, %s, %s)
               ON CONFLICT (host_id, bucket_s, ts) DO UPDATE SET metrics = excluded.metrics""",
            [(host_id, bucket, ts, Jsonb(metrics)) for ts, metrics in totals.items()],
        )
    return len(totals)


def rolled_until(conn, host_id: int, bucket: int) -> int:
    newest = conn.execute("SELECT MAX(ts) AS ts FROM fleet_rollups WHERE host_id = %s AND bucket_s = %s",
                          (host_id, bucket)).fetchone()["ts"]
    return 0 if newest is None else newest + bucket


def history(host_id: int, window: str, now: int, metric: str | None = None) -> dict:
    """Rollups for the buckets that have them, raw samples for what came after."""
    cfg = HISTORY_WINDOWS[window]
    bucket, source = cfg["bucket"], cfg["source"]
    start = now - cfg["seconds"]
    totals: Totals = {}
    with _db() as conn:
        raw_from = start
        if source:
            start -= start % bucket
            rolled = rolled_until(conn, host_id, source)
            raw_from = max(start, rolled)
            for row in conn.execute("SELECT ts, metrics FROM fleet_rollups WHERE host_id = %s AND bucket_s = %s AND ts >= %s",
                                    (host_id, source, start)):
                add_rollup(totals, row["ts"], bucket, row["metrics"])
        for row in conn.execute("SELECT ts, payload FROM fleet_samples WHERE host_id = %s AND ts >= %s", (host_id, raw_from)):
            add_sample(totals, row["ts"], bucket, row["payload"])
    keys, points = means(totals, metric)
    return {"host_id": host_id, "window": window, "bucket_seconds": bucket, "metrics": keys, "points": points}
