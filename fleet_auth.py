from __future__ import annotations

import hashlib
import hmac
import os
from typing import Any

from fastapi import HTTPException, Header, Request

from fleet_store import _db


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _admin_hashes() -> set[str]:
    """All accepted admin token hashes. Both env vars may hold a
    comma-separated list so extra clients (e.g. the Argus dashboard)
    can have their own token without rotating existing ones."""
    hashes: set[str] = set()
    for tok in os.getenv("FLEET_ADMIN_TOKEN", "").split(","):
        tok = tok.strip()
        if tok:
            hashes.add(_hash_token(tok))
    for h in os.getenv("FLEET_ADMIN_TOKEN_HASH", "").lower().split(","):
        h = h.strip()
        if h:
            hashes.add(h)
    return hashes


def _bootstrap_hash() -> str | None:
    """Optional separate token agents use only for registration."""
    raw = os.getenv("FLEET_BOOTSTRAP_TOKEN", "").strip()
    if raw:
        return _hash_token(raw)
    h = os.getenv("FLEET_BOOTSTRAP_TOKEN_HASH", "").strip().lower()
    return h or None


def _extract_bearer(request: Request, authorization: str | None) -> str:
    if authorization:
        parts = authorization.strip().split(None, 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
    hdr = request.headers.get("x-fleet-token", "").strip()
    if hdr:
        return hdr
    return ""


async def require_admin(
    request: Request,
    authorization: str | None = Header(default=None),
) -> str:
    expected = _admin_hashes()
    if not expected:
        raise HTTPException(status_code=503, detail="fleet admin token not configured")
    token = _extract_bearer(request, authorization)
    if not token:
        raise HTTPException(status_code=401, detail="missing bearer token")
    hashed = _hash_token(token)
    if not any(hmac.compare_digest(hashed, e) for e in expected):
        raise HTTPException(status_code=403, detail="invalid token")
    return token


async def require_bootstrap(
    request: Request,
    authorization: str | None = Header(default=None),
) -> str:
    """Accepts either the bootstrap token or the admin token."""
    token = _extract_bearer(request, authorization)
    if not token:
        raise HTTPException(status_code=401, detail="missing bearer token")
    hashed = _hash_token(token)
    if (b := _bootstrap_hash()) and hmac.compare_digest(hashed, b):
        return token
    if any(hmac.compare_digest(hashed, a) for a in _admin_hashes()):
        return token
    raise HTTPException(status_code=403, detail="invalid token")


async def require_host_key(
    request: Request,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    token = _extract_bearer(request, authorization)
    if not token:
        raise HTTPException(status_code=401, detail="missing bearer token")
    h = _hash_token(token)
    with _db() as conn:
        row = conn.execute(
            """SELECT k.id AS key_id, k.host_id, h.host_uuid, h.hostname, h.enabled
               FROM fleet_api_keys k
               JOIN fleet_hosts h ON h.id = k.host_id
               WHERE k.key_hash = %s AND k.kind = 'host'""",
            (h,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=403, detail="invalid host key")
    if not row["enabled"]:
        raise HTTPException(status_code=403, detail="host disabled")
    return row
