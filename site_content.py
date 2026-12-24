from pathlib import Path
from urllib.parse import quote

from fastapi import HTTPException

from settings import DEFAULT_CHANGELOG, PHOTOS_DIR, SITE_CHANGELOG


def _photo_placeholder(title: str, subtitle: str, accent: str) -> str:
    svg = f"""
    <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1200 700">
      <defs>
        <linearGradient id="g" x1="0" x2="1" y1="0" y2="1">
          <stop offset="0%" stop-color="#08111d"/>
          <stop offset="100%" stop-color="{accent}"/>
        </linearGradient>
      </defs>
      <rect width="1200" height="700" fill="url(#g)"/>
      <circle cx="1020" cy="120" r="140" fill="rgba(255,255,255,0.08)"/>
      <circle cx="240" cy="610" r="180" fill="rgba(255,255,255,0.06)"/>
      <g stroke="rgba(255,255,255,0.14)" stroke-width="2" fill="none">
        <path d="M100 520h1000"/>
        <path d="M100 420h1000"/>
        <path d="M100 320h1000"/>
      </g>
      <text x="90" y="180" fill="white" font-family="system-ui, sans-serif" font-size="78" font-weight="700">{title}</text>
      <text x="94" y="246" fill="rgba(255,255,255,0.8)" font-family="system-ui, sans-serif" font-size="28">{subtitle}</text>
      <rect x="92" y="412" width="240" height="150" rx="26" fill="rgba(255,255,255,0.08)" stroke="rgba(255,255,255,0.12)"/>
      <rect x="372" y="360" width="280" height="202" rx="26" fill="rgba(255,255,255,0.1)" stroke="rgba(255,255,255,0.14)"/>
      <rect x="692" y="280" width="416" height="282" rx="30" fill="rgba(255,255,255,0.12)" stroke="rgba(255,255,255,0.18)"/>
    </svg>
    """
    return f"data:image/svg+xml,{quote(svg.strip())}"


def _site_photos() -> list[dict]:
    photos = []
    if PHOTOS_DIR.exists():
        for path in sorted(PHOTOS_DIR.iterdir()):
            if path.is_file() and path.suffix.lower() in {".jpg", ".jpeg", ".png", ".webp", ".gif"}:
                photos.append(
                    {
                        "title": path.stem.replace("-", " ").replace("_", " ").title(),
                        "caption": "Local photo asset",
                        "src": f"/media/{path.name}",
                    }
                )
    if photos:
        return photos[:12]
    return [
        {
            "title": "Cluster racks",
            "caption": "Drop real rack photos into the photos directory to replace the placeholders.",
            "src": _photo_placeholder("Cluster racks", "Default placeholder until local photos are added.", "#4f8ef7"),
        },
        {
            "title": "Node line-up",
            "caption": "Designed to keep the carousel working before image assets exist.",
            "src": _photo_placeholder("Node line-up", "Five Proxmox nodes and the K3s control plane.", "#2dd4bf"),
        },
        {
            "title": "Live console",
            "caption": "SSE-fed request history inspired by HelloESP's public feed.",
            "src": _photo_placeholder("Live console", "Traffic, history, and guestbook all in one surface.", "#f59e0b"),
        },
    ]


def _site_changelog() -> list[dict]:
    if isinstance(SITE_CHANGELOG, list) and SITE_CHANGELOG:
        cleaned = []
        for item in SITE_CHANGELOG:
            if not isinstance(item, dict):
                continue
            cleaned.append(
                {
                    "date": str(item.get("date", "")).strip() or "unknown",
                    "title": str(item.get("title", "")).strip() or "Update",
                    "body": str(item.get("body", "")).strip() or "",
                }
            )
        if cleaned:
            return cleaned[:10]
    return DEFAULT_CHANGELOG


def _safe_photo_path(filename: str) -> Path:
    candidate = (PHOTOS_DIR / filename).resolve()
    if not str(candidate).startswith(str(PHOTOS_DIR.resolve())):
        raise HTTPException(status_code=404, detail="Not found")
    if not candidate.exists() or not candidate.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    return candidate
