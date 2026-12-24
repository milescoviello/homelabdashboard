"""Installs the agent for real, as root, against a stand-in server, then removes it. For CI machines only.

    sudo python3 tests/installer_check.py agent/dist/fleet-agent
"""

import http.server
import json
import os
import pathlib
import platform
import subprocess
import sys
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
ENV_FILE = pathlib.Path("/etc/fleet-agent.env")
STATE = pathlib.Path("/var/lib/fleet-agent")
AGENT = pathlib.Path("/usr/local/bin/fleet-agent")
LOG = pathlib.Path("/var/log/fleet-agent.log")
LABEL = "com.milescoviello.fleet-agent"
PLIST = pathlib.Path(f"/Library/LaunchDaemons/{LABEL}.plist")
UNIT = pathlib.Path("/etc/systemd/system/fleet-agent.service")
MAC = platform.system() == "Darwin"
BOOTSTRAP = "boot it's $HOME `id` \\ \"x\""
NAME = "Sam's test machine"

registered, pushes = [], []


class Server(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        token = self.headers["Authorization"].removeprefix("Bearer ")
        if self.path.endswith("/register") and token == BOOTSTRAP:
            registered.append(body)
            self.answer(200, {"host_id": 1, "api_key": "host-key"})
        elif self.path.endswith("/ingest") and token == "host-key":
            pushes.append(body)
            self.answer(200, {"ok": True})
        else:
            self.answer(403, {"detail": "refused"})

    def answer(self, status, body):
        self.send_response(status)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *_):
        pass


def wait_for(what, condition, seconds=40):
    end = time.time() + seconds
    while time.time() < end:
        if condition():
            print(f"ok    {what}", flush=True)
            return
        time.sleep(0.5)
    if LOG.exists():
        print(LOG.read_text()[-2000:])
    raise SystemExit(f"FAIL  {what}")


def output(*command):
    return subprocess.run(command, capture_output=True, text=True).stdout.strip()


def agent_pid():
    if not MAC:
        return int(output("systemctl", "show", "-p", "MainPID", "--value", "fleet-agent.service") or 0)
    lines = [line.split("=")[1] for line in output("launchctl", "print", f"system/{LABEL}").splitlines() if "\tpid =" in line]
    return int(lines[0]) if lines else 0


def install(server, binary):
    subprocess.run(
        ["bash", ROOT / "agent/install.sh", "--server", server, "--bootstrap", BOOTSTRAP, "--tags", "ci,test",
         "--display-name", NAME, "--interval", "5", "--bin-path", binary],
        check=True,
    )


def uninstall():
    if MAC:
        subprocess.run(["launchctl", "bootout", f"system/{LABEL}"], check=False)
        PLIST.unlink(missing_ok=True)
    else:
        subprocess.run(["systemctl", "disable", "--now", "fleet-agent.service"], check=False)
        UNIT.unlink(missing_ok=True)
        subprocess.run(["systemctl", "daemon-reload"], check=False)
    for path in (ENV_FILE, STATE / "state.json", AGENT, LOG):
        path.unlink(missing_ok=True)
    if STATE.exists():
        STATE.rmdir()


def check(url, binary):
    install(url, binary)
    wait_for("the agent registers with its name and tags",
             lambda: registered and registered[0]["display_name"] == NAME and "ci" in str(registered[0]["tags"]))
    wait_for("it pushes samples", lambda: len(pushes) >= 2 and pushes[-1].get("cpu") and pushes[-1].get("mem"))
    wait_for("the bootstrap token is off the disk", lambda: "BOOTSTRAP" not in ENV_FILE.read_text())
    wait_for("only root can read the settings", lambda: ENV_FILE.stat().st_mode & 0o777 == 0o600)
    if MAC:
        wait_for("the plist holds no token", lambda: BOOTSTRAP not in PLIST.read_text() and "host-key" not in PLIST.read_text())
    pid, count = agent_pid(), len(pushes)
    os.kill(pid, 9)
    wait_for("it comes back after a crash", lambda: agent_pid() not in (0, pid) and len(pushes) > count)
    install(url, binary)
    count = len(pushes)
    wait_for("installing again keeps it running", lambda: len(pushes) > count)
    wait_for("and does not register again", lambda: len(registered) == 1)


def main():
    if os.geteuid() != 0:
        raise SystemExit("run as root")
    if AGENT.exists() or ENV_FILE.exists():
        raise SystemExit("an agent is already installed here; this check would replace it")
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Server)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        check(f"http://127.0.0.1:{server.server_port}", sys.argv[1])
    finally:
        uninstall()
    wait_for("nothing is left behind", lambda: not any(p.exists() for p in (AGENT, ENV_FILE, STATE, PLIST, UNIT)))


if __name__ == "__main__":
    main()
