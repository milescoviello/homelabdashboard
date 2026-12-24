import asyncio
import http.server
import threading
import unittest

from fleet_gate import FleetGate, GateSettings

ENV = {
    "FLEET_AUTH_VERIFY_URL": "https://auth.example.com/api/authz/auth-request",
    "FLEET_AUTH_LOGIN_URL": "https://auth.example.com/",
    "FLEET_PUBLIC_ORIGIN": "https://stats.example.com",
}
INTERNET = {"cf-ray": "abc", "host": "stats.example.com"}


class Gate(unittest.TestCase):
    def setUp(self):
        self.asked = []
        self.answer = 200

    async def verify(self, session, target, method):
        self.asked.append((session, target, method))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def gate(self, env=ENV):
        async def server(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"served"})

        return FleetGate(server, GateSettings(env), self.verify)

    def request(self, path, headers=INTERNET, method="GET", query=b"", gate=None):
        sent = []

        async def send(message):
            sent.append(message)

        scope = {"type": "http", "path": path, "method": method, "query_string": query,
                 "headers": [(k.encode(), v.encode()) for k, v in headers.items()]}
        asyncio.run((gate or self.gate())(scope, None, send))
        return sent[0]["status"], dict(sent[0]["headers"]), sent[1]["body"]

    def test_the_local_network_is_not_asked(self):
        self.assertEqual(self.request("/api/fleet/v1/hosts", {"host": "192.0.2.5"})[2], b"served")
        self.assertEqual(self.asked, [])

    def test_agents_push_from_the_internet_without_a_login(self):
        self.assertEqual(self.request("/api/fleet/v1/ingest", method="POST")[2], b"served")

    def test_the_public_dashboard_is_open(self):
        for path in ("/", "/history", "/api/metrics", "/fleeting"):
            self.assertEqual(self.request(path)[2], b"served", path)

    def test_a_page_without_a_session_goes_to_the_login_and_back(self):
        status, headers, _ = self.request("/fleet/host/3", query=b"window=week")
        self.assertEqual(status, 302)
        self.assertEqual(
            headers[b"location"],
            b"https://auth.example.com/?rd=https%3A%2F%2Fstats.example.com%2Ffleet%2Fhost%2F3%3Fwindow%3Dweek",
        )

    def test_the_api_without_a_session_is_refused(self):
        for path in ("hosts", "register", "admin/issue-bootstrap", "agent/install.sh", "ingest/", "ingest/../hosts"):
            self.assertEqual(self.request(f"/api/fleet/v1/{path}")[0], 401, path)

    def test_a_token_alone_does_not_pass(self):
        self.assertEqual(self.request("/api/fleet/v1/hosts", {**INTERNET, "authorization": "Bearer t"})[0], 401)

    def test_the_public_host_name_is_gated_without_the_cloudflare_header(self):
        self.assertEqual(self.request("/api/fleet/v1/hosts", {"host": "Stats.example.com"})[0], 401)

    def test_a_session_the_login_server_accepts_passes_and_is_remembered(self):
        gate = self.gate()
        signed_in = {**INTERNET, "cookie": "theme=dark; authelia_session=s1"}
        for _ in range(3):
            self.assertEqual(self.request("/fleet", signed_in, gate=gate)[2], b"served")
        self.assertEqual(self.asked, [("s1", "https://stats.example.com/fleet", "GET")])

    def test_a_session_the_login_server_refuses_is_asked_again(self):
        gate, self.answer = self.gate(), 401
        stale = {**INTERNET, "cookie": "authelia_session=old"}
        self.assertEqual(self.request("/fleet", stale, gate=gate)[0], 302)
        self.assertEqual(self.request("/api/fleet/v1/hosts", stale, gate=gate)[0], 401)
        self.assertEqual(len(self.asked), 2)

    def test_a_redirect_from_the_login_server_is_not_a_yes(self):
        self.answer = 302
        self.assertEqual(self.request("/fleet", {**INTERNET, "cookie": "authelia_session=s"})[0], 302)

    def test_a_login_server_that_does_not_answer_refuses(self):
        self.answer = ConnectionRefusedError("down")
        self.assertEqual(self.request("/fleet", {**INTERNET, "cookie": "authelia_session=s"})[0], 503)

    def test_without_settings_the_internet_is_refused_and_the_local_network_served(self):
        gate = self.gate({})
        self.assertEqual(self.request("/fleet", gate=gate)[0], 403)
        self.assertEqual(self.request("/fleet", {"host": "192.0.2.5"}, gate=gate)[2], b"served")

    def test_the_login_server_is_asked_with_the_session_and_the_page(self):
        seen = []

        class LoginServer(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append((self.headers["Cookie"], self.headers["X-Original-URL"], self.headers["X-Original-Method"]))
                self.send_response({"authelia_session=good": 200, "authelia_session=half": 302}.get(self.headers["Cookie"], 401))
                self.send_header("Location", "/elsewhere")
                self.end_headers()

            def log_message(self, *_):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), LoginServer)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        gate = self.gate({**ENV, "FLEET_AUTH_VERIFY_URL": f"http://127.0.0.1:{server.server_port}/"})
        gate.verify = gate._ask_auth_server
        for session, status in (("good", 200), ("half", 302), ("bad", 302)):
            self.assertEqual(self.request("/fleet", {**INTERNET, "cookie": f"authelia_session={session}"}, gate=gate)[0], status)
        self.assertEqual(seen[0], ("authelia_session=good", "https://stats.example.com/fleet", "GET"))
        self.assertEqual(len(seen), 3)

    def test_half_the_settings_is_an_error(self):
        with self.assertRaises(ValueError):
            GateSettings({"FLEET_AUTH_VERIFY_URL": "https://auth.example.com"})


if __name__ == "__main__":
    unittest.main()
