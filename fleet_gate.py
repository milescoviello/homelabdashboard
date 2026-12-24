"""A login in front of the fleet pages and API for requests from the internet.

Requests that come through Cloudflare carry a `cf-ray` header, which the visitor cannot remove. LAN clients
reach the server directly and are not asked.
"""

import asyncio
import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Awaitable, Callable
from urllib.parse import quote, urlsplit

AGENT_PUSH_PATH = "/api/fleet/v1/ingest"
SESSION_TRUST_SECONDS = 30
VERIFY_TIMEOUT_SECONDS = 5

Verify = Callable[[str, str, str], Awaitable[int]]


class GateSettings:
    def __init__(self, env=os.environ):
        self.verify_url = env.get("FLEET_AUTH_VERIFY_URL", "").strip()
        self.login_url = env.get("FLEET_AUTH_LOGIN_URL", "").strip()
        self.public_origin = env.get("FLEET_PUBLIC_ORIGIN", "").strip().rstrip("/")
        self.cookie = env.get("FLEET_AUTH_COOKIE", "authelia_session").strip()
        parts = (self.verify_url, self.login_url, self.public_origin)
        if any(parts) and not all(parts):
            raise ValueError("set FLEET_AUTH_VERIFY_URL, FLEET_AUTH_LOGIN_URL and FLEET_PUBLIC_ORIGIN together")
        self.configured = all(parts)


class FleetGate:
    def __init__(self, app, settings: GateSettings | None = None, verify: Verify | None = None):
        self.app = app
        self.settings = settings or GateSettings()
        self.verify = verify or self._ask_auth_server
        self.trusted_until: dict[str, float] = {}

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not self._applies(scope):
            await self.app(scope, receive, send)
            return
        refusal = await self._refusal(scope)
        if refusal is None:
            await self.app(scope, receive, send)
            return
        status, headers, body = refusal
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body})

    def _applies(self, scope) -> bool:
        path = scope["path"]
        if not (path == "/fleet" or path.startswith(("/fleet/", "/api/fleet/"))):
            return False
        if path == AGENT_PUSH_PATH:
            return False
        headers = dict(scope["headers"])
        host = headers.get(b"host", b"").decode("latin-1").lower()
        return b"cf-ray" in headers or (self.settings.configured and host == urlsplit(self.settings.public_origin).netloc)

    async def _refusal(self, scope):
        if not self.settings.configured:
            return _json(403, "fleet is only served on the local network: no login server is configured")
        session = _cookie(scope["headers"], self.settings.cookie)
        if not session:
            return self._login(scope)
        if time.monotonic() < self.trusted_until.get(session, 0):
            return None
        target = self.settings.public_origin + _path_and_query(scope)
        try:
            status = await self.verify(session, target, scope["method"])
        except OSError as exc:
            print(f"fleet login check failed: {exc!r}", flush=True)
            return _json(503, "the login server is not answering")
        if status != 200:
            return self._login(scope)
        self._trust(session)
        return None

    def _trust(self, session: str) -> None:
        now = time.monotonic()
        self.trusted_until = {s: until for s, until in self.trusted_until.items() if until > now}
        self.trusted_until[session] = now + SESSION_TRUST_SECONDS

    def _login(self, scope):
        if scope["path"].startswith("/api/") or scope["method"] != "GET":
            return _json(401, "login required")
        back_to = quote(self.settings.public_origin + _path_and_query(scope), safe="")
        location = f"{self.settings.login_url}?rd={back_to}"
        return 302, [(b"location", location.encode()), (b"cache-control", b"no-store")], b""

    async def _ask_auth_server(self, session: str, target: str, method: str) -> int:
        headers = {
            "X-Original-URL": target,
            "X-Original-Method": method,
            "Cookie": f"{self.settings.cookie}={session}",
            "User-Agent": "homelab-stats",
        }
        return await asyncio.to_thread(_status_of, urllib.request.Request(self.settings.verify_url, headers=headers))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


def _status_of(request: urllib.request.Request) -> int:
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=VERIFY_TIMEOUT_SECONDS) as answer:
            return answer.status
    except urllib.error.HTTPError as refusal:
        return refusal.code


def _cookie(headers, name: str) -> str:
    for key, value in headers:
        if key == b"cookie":
            for pair in value.decode("latin-1").split(";"):
                found, _, content = pair.strip().partition("=")
                if found == name:
                    return content
    return ""


def _path_and_query(scope) -> str:
    query = scope.get("query_string", b"").decode("latin-1")
    return quote(scope["path"]) + (f"?{query}" if query else "")


def _json(status: int, detail: str):
    body = json.dumps({"detail": detail}).encode()
    return status, [(b"content-type", b"application/json"), (b"cache-control", b"no-store")], body
