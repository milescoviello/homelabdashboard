"""Floorplans and their background images. Images are in the database: every server has to serve them."""

import asyncio
import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import Response

from floorplan_image import MAX_IMAGE_BYTES, ImageTooLarge, image_type, read_limited
from fleet_auth import require_admin
from fleet_store import _db

router = APIRouter(prefix="/api/fleet/v1", tags=["fleet"])

_COLUMNS = "id, name, width, height, is_default, created_at, image IS NOT NULL AS has_image, image_updated_at"


@router.get("/floorplans")
async def fleet_floorplans_list(_: str = Depends(require_admin)) -> dict[str, Any]:
    with _db() as conn:
        rows = conn.execute(f"SELECT {_COLUMNS} FROM fleet_floorplans ORDER BY id ASC").fetchall()
    return {"floorplans": rows}


@router.post("/floorplans")
async def fleet_floorplans_create(payload: dict, _: str = Depends(require_admin)) -> dict[str, Any]:
    now = int(time.time())
    name = (payload.get("name") or "").strip() or f"plan-{now}"
    with _db() as conn:
        if payload.get("is_default"):
            conn.execute("UPDATE fleet_floorplans SET is_default = FALSE")
        return conn.execute(
            f"""INSERT INTO fleet_floorplans (name, width, height, is_default, created_at)
                VALUES (%s, %s, %s, %s, %s) RETURNING {_COLUMNS}""",
            (name, int(payload.get("width") or 1000), int(payload.get("height") or 600),
             bool(payload.get("is_default", False)), now),
        ).fetchone()


@router.put("/floorplans/{plan_id}/image")
async def fleet_floorplan_image_set(
    plan_id: int, width: int, height: int, request: Request, _: str = Depends(require_admin),
) -> dict[str, Any]:
    if not (0 < width <= 20000 and 0 < height <= 20000):
        raise HTTPException(status_code=400, detail="width and height must be the image's size in pixels")
    try:
        image = await read_limited(request.stream(), MAX_IMAGE_BYTES)
    except ImageTooLarge:
        raise HTTPException(status_code=413, detail=f"the image is over {MAX_IMAGE_BYTES // 1_000_000} MB") from None
    kind = image_type(image)
    if kind is None:
        raise HTTPException(status_code=415, detail="not a PNG, JPEG or WebP image")
    row = await asyncio.to_thread(_store_image, plan_id, image, kind, width, height)
    if row is None:
        raise HTTPException(status_code=404, detail="floorplan not found")
    return row


def _store_image(plan_id: int, image: bytes, kind: str, width: int, height: int) -> dict[str, Any] | None:
    with _db() as conn:
        return conn.execute(
            f"""UPDATE fleet_floorplans SET image = %s, image_type = %s, width = %s, height = %s, image_updated_at = %s
                WHERE id = %s RETURNING {_COLUMNS}""",
            (image, kind, width, height, int(time.time()), plan_id),
        ).fetchone()


@router.get("/floorplans/{plan_id}/image")
async def fleet_floorplan_image(plan_id: int, _: str = Depends(require_admin)) -> Response:
    with _db() as conn:
        row = conn.execute("SELECT image, image_type FROM fleet_floorplans WHERE id = %s", (plan_id,)).fetchone()
    if row is None or row["image"] is None:
        raise HTTPException(status_code=404, detail="no image")
    return Response(bytes(row["image"]), media_type=row["image_type"], headers={"Cache-Control": "private, no-store"})
