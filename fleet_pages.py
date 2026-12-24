from __future__ import annotations

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse

from fleet_store import BASE_DIR

pages_router = APIRouter(prefix="/fleet", tags=["fleet-pages"])


@pages_router.get("")
async def fleet_index():
    return FileResponse(BASE_DIR / "fleet.html")


@pages_router.get("/")
async def fleet_index_slash():
    return FileResponse(BASE_DIR / "fleet.html")


@pages_router.get("/host/{host_id:int}")
async def fleet_host_page(host_id: int):
    return FileResponse(BASE_DIR / "fleet_host.html")


@pages_router.get("/map")
async def fleet_map_page():
    return FileResponse(BASE_DIR / "fleet_map.html")


@pages_router.get("/alerts")
async def fleet_alerts_page():
    return FileResponse(BASE_DIR / "fleet_alerts.html")


@pages_router.get("/rules")
async def fleet_rules_page():
    return FileResponse(BASE_DIR / "fleet_rules.html")


@pages_router.get("/login")
async def fleet_login_page():
    return FileResponse(BASE_DIR / "fleet_login.html")


_STATIC_ALLOW = {"fleet.css", "fleet.js", "fleet-charts.js"}


@pages_router.get("/static/{filename}")
async def fleet_static(filename: str):
    if filename not in _STATIC_ALLOW:
        raise HTTPException(status_code=404, detail="not found")
    path = BASE_DIR / "fleet_static" / filename
    if not path.exists():
        raise HTTPException(status_code=404, detail="not found")
    return FileResponse(path)
