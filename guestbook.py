import time

from fastapi import HTTPException, Request

from db import _db_connect
from settings import MOD_TOKEN


def _serialize_guestbook_row(row: dict) -> dict:
    return {
        "id": row["id"],
        "ts": row["ts"],
        "name": row["name"],
        "message": row["message"],
        "status": row["status"],
    }


def _serialize_guestbook_mod_row(row: dict) -> dict:
    entry = _serialize_guestbook_row(row)
    entry["client_ip"] = row["client_ip"]
    return entry


def _db_guestbook_public(limit: int) -> list[dict]:
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT id, ts, name, message, status, client_ip
            FROM guestbook_entries
            WHERE status = 'approved'
            ORDER BY ts DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return [_serialize_guestbook_row(row) for row in rows]


def _db_guestbook_pending(limit: int) -> list[dict]:
    with _db_connect() as conn:
        rows = conn.execute(
            """
            SELECT id, ts, name, message, status, client_ip
            FROM guestbook_entries
            WHERE status = 'pending'
            ORDER BY ts ASC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return [_serialize_guestbook_mod_row(row) for row in rows]


def _db_guestbook_last_submit_ts(client_ip: str) -> int | None:
    with _db_connect() as conn:
        row = conn.execute(
            "SELECT ts FROM guestbook_entries WHERE client_ip = %s ORDER BY ts DESC LIMIT 1",
            (client_ip,),
        ).fetchone()
    return int(row["ts"]) if row else None


def _db_guestbook_submit(entry: dict) -> int:
    with _db_connect() as conn:
        cur = conn.execute(
            """
            INSERT INTO guestbook_entries (ts, name, message, client_ip, status)
            VALUES (%s, %s, %s, %s, 'pending')
            RETURNING id
            """,
            (entry["ts"], entry["name"], entry["message"], entry["client_ip"]),
        )
        return int(cur.fetchone()["id"])


def _db_guestbook_moderate(entry_id: int, action: str, moderator: str) -> bool:
    status = "approved" if action == "approve" else "rejected"
    with _db_connect() as conn:
        cur = conn.execute(
            """
            UPDATE guestbook_entries
            SET status = %s, moderated_ts = %s, moderated_by = %s
            WHERE id = %s AND status = 'pending'
            """,
            (status, int(time.time()), moderator, entry_id),
        )
        return cur.rowcount > 0


def _db_guestbook_counts() -> dict:
    with _db_connect() as conn:
        row = conn.execute(
            """
            SELECT
                SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END) AS approved,
                SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending
            FROM guestbook_entries
            """
        ).fetchone()
    return {
        "approved": int(row["approved"] or 0) if row else 0,
        "pending": int(row["pending"] or 0) if row else 0,
    }


def _sanitize_guestbook_text(value: str, max_len: int) -> str:
    cleaned = " ".join((value or "").strip().split())
    return cleaned[:max_len]


def _moderation_token(request: Request) -> str:
    return request.headers.get("x-mod-token", "").strip()


def _require_mod_token(request: Request) -> str:
    if not MOD_TOKEN:
        raise HTTPException(status_code=503, detail="Moderation is not configured.")
    provided = _moderation_token(request)
    if provided != MOD_TOKEN:
        raise HTTPException(status_code=403, detail="Invalid moderation token.")
    return "moderator"
