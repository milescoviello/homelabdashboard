import json
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATABASE_URL = os.environ["DATABASE_URL"]
PHOTOS_DIR = Path(os.getenv("PHOTO_DIR", str(BASE_DIR / "photos")))

DEFAULT_PVE_IPS: list[str] = []

HISTORY_WINDOWS = {
    "day": {"seconds": 24 * 3600, "bucket": 5 * 60},
    "week": {"seconds": 7 * 24 * 3600, "bucket": 3600},
    "month": {"seconds": 30 * 24 * 3600, "bucket": 6 * 3600},
}

WEATHER_CODES = {
    0: "Clear",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Rime fog",
    51: "Light drizzle",
    53: "Drizzle",
    55: "Dense drizzle",
    56: "Freezing drizzle",
    57: "Dense freezing drizzle",
    61: "Light rain",
    63: "Rain",
    65: "Heavy rain",
    66: "Freezing rain",
    67: "Heavy freezing rain",
    71: "Light snow",
    73: "Snow",
    75: "Heavy snow",
    77: "Snow grains",
    80: "Rain showers",
    81: "Heavy showers",
    82: "Violent showers",
    85: "Snow showers",
    86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm and hail",
    99: "Severe thunderstorm and hail",
}

DEFAULT_CHANGELOG = [
    {
        "date": "2026-04-22",
        "title": "History and console rollout",
        "body": "Added SQLite-backed history, hall-of-fame summaries, CSV export, and a live request console with SSE.",
    },
    {
        "date": "2026-04-22",
        "title": "Weather and guestbook support",
        "body": "Added cached outdoor weather fetches plus guestbook submission, moderation, and rate limiting.",
    },
    {
        "date": "2026-04-22",
        "title": "Cluster-focused cleanup",
        "body": "Moved Proxmox access into environment config and cleaned up the live dashboard links and empty states.",
    },
]


def _env_list(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name, "")
    if not raw.strip():
        return default
    values = [value.strip() for value in raw.split(",")]
    return [value for value in values if value] or default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)).strip())
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)).strip())
    except ValueError:
        return default


def _env_json(name: str, default):
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return default


PVE_TOKEN = os.getenv("PVE_TOKEN", "").strip()
PVE_IPS = _env_list("PVE_IPS", DEFAULT_PVE_IPS)
PVE_TIMEOUT = _env_float("PVE_TIMEOUT", 4.0)
PVE_HDR = {"Authorization": f"PVEAPIToken={PVE_TOKEN}"} if PVE_TOKEN else {}
PVE_SSH_USER = os.getenv("PVE_SSH_USER", "root").strip() or "root"
# Key-only: on the PVE side this key is pinned to a forced command that prints CPU temps (see k8s.yml).
PVE_SSH_KEY_FILE = os.getenv("PVE_SSH_KEY_FILE", "/etc/homelab-stats/pve-ssh-key").strip()
K8S_NODE_NAME = os.getenv("K8S_NODE_NAME", "").strip()
LIVE_INTERVAL_SECONDS = max(_env_int("LIVE_INTERVAL_SECONDS", 5), 1)
SNAPSHOT_INTERVAL_SECONDS = max(_env_int("SNAPSHOT_INTERVAL_SECONDS", 60), LIVE_INTERVAL_SECONDS)
CONSOLE_LIMIT = max(_env_int("CONSOLE_LIMIT", 50), 10)
WEATHER_PROXY_URL = os.getenv("WEATHER_PROXY_URL", "").strip()
WEATHER_LAT = os.getenv("WEATHER_LAT", "").strip()
WEATHER_LON = os.getenv("WEATHER_LON", "").strip()
WEATHER_LABEL = os.getenv("WEATHER_LABEL", "Outdoor weather").strip() or "Outdoor weather"
WEATHER_CACHE_SECONDS = max(_env_int("WEATHER_CACHE_SECONDS", 600), 60)
GUESTBOOK_RATE_LIMIT_SECONDS = max(_env_int("GUESTBOOK_RATE_LIMIT_SECONDS", 300), 10)
GUESTBOOK_MAX_NAME = max(_env_int("GUESTBOOK_MAX_NAME", 40), 8)
GUESTBOOK_MAX_MESSAGE = max(_env_int("GUESTBOOK_MAX_MESSAGE", 280), 80)
GUESTBOOK_PUBLIC_LIMIT = max(_env_int("GUESTBOOK_PUBLIC_LIMIT", 12), 4)
MOD_TOKEN = os.getenv("GUESTBOOK_MOD_TOKEN", "").strip()
SITE_CHANGELOG = _env_json("SITE_CHANGELOG_JSON", DEFAULT_CHANGELOG)
