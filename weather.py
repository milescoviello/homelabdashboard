import asyncio
import time

import httpx

from settings import (
    WEATHER_CACHE_SECONDS, WEATHER_CODES, WEATHER_LABEL, WEATHER_LAT, WEATHER_LON, WEATHER_PROXY_URL,
)

_weather_cache: dict = {"configured": False}
_weather_cache_ts = 0
_weather_lock = asyncio.Lock()


def _weather_params() -> dict:
    params = {
        "current": "temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,is_day,wind_speed_10m",
        "timezone": "auto",
    }
    if WEATHER_LAT and WEATHER_LON:
        params["latitude"] = WEATHER_LAT
        params["longitude"] = WEATHER_LON
    return params


def _normalize_weather(payload: dict, source: str) -> dict:
    current = payload.get("current") or payload.get("current_weather") or payload
    if not isinstance(current, dict):
        return {"configured": False, "label": WEATHER_LABEL}

    code = current.get("weather_code")
    if code is None and "weathercode" in current:
        code = current.get("weathercode")
    temp = current.get("temperature_2m")
    if temp is None and "temperature" in current:
        temp = current.get("temperature")
    wind = current.get("wind_speed_10m")
    if wind is None and "windspeed" in current:
        wind = current.get("windspeed")
    humidity = current.get("relative_humidity_2m")
    apparent = current.get("apparent_temperature")
    is_day = current.get("is_day")

    return {
        "configured": True,
        "label": WEATHER_LABEL,
        "source": source,
        "temperature_c": temp,
        "apparent_c": apparent,
        "humidity_pct": humidity,
        "wind_kph": wind,
        "code": code,
        "summary": WEATHER_CODES.get(int(code), "Weather") if code is not None else "Weather",
        "is_day": is_day,
        "ts": int(time.time()),
    }


async def _fetch_weather() -> dict:
    global _weather_cache, _weather_cache_ts

    async with _weather_lock:
        now = time.time()
        if now - _weather_cache_ts < WEATHER_CACHE_SECONDS and _weather_cache:
            return _weather_cache

        try:
            params = _weather_params()
            if WEATHER_PROXY_URL:
                async with httpx.AsyncClient(timeout=8) as client:
                    response = await client.get(WEATHER_PROXY_URL, params=params)
            elif WEATHER_LAT and WEATHER_LON:
                async with httpx.AsyncClient(timeout=8) as client:
                    response = await client.get("https://api.open-meteo.com/v1/forecast", params=params)
            else:
                _weather_cache = {"configured": False, "label": WEATHER_LABEL}
                _weather_cache_ts = now
                return _weather_cache

            response.raise_for_status()
            _weather_cache = _normalize_weather(
                response.json(),
                "proxy" if WEATHER_PROXY_URL else "open-meteo",
            )
        except Exception as exc:
            print(f"weather fetch error: {exc}", flush=True)
            _weather_cache = {
                "configured": bool(WEATHER_PROXY_URL or (WEATHER_LAT and WEATHER_LON)),
                "label": WEATHER_LABEL,
                "error": "Weather fetch failed.",
            }
        _weather_cache_ts = now
        return _weather_cache
