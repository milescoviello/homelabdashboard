# Fleet — homelab metrics, alerts, and iPhone app

Built on top of the existing `homelab-stats` deployment so the public
dashboard at `stats.milescoviello.com` keeps working untouched. The fleet
subsystem lives under `/api/fleet/v1/*` (auth-gated) and `/fleet/*` (admin
web UI), sharing the same FastAPI process and Postgres database.


---

## What it provides

- A central ingest API that any number of hosts can push 30-second
  metric snapshots to, over LAN or the public domain.
- A web admin UI (`/fleet`) with host grid, per-host history charts,
  three-mode map (network topology / geographic / floorplan), an alerts
  page, and an alert-rule editor.
- A Go agent that runs as a systemd unit, OpenRC service, Windows
  service, or Docker container — same binary, same protocol, on Linux
  amd64/arm64/386/arm, Windows amd64, macOS amd64/arm64.
- A SwiftUI iPhone app (built with `xtool`, no Mac required) that
  mirrors the web UI on the phone, with local push notifications for
  alerts.
- A server-side alert engine that evaluates every rule against every
  host every ~30 s and writes to `fleet_alerts` (read by the iOS app and
  the web UI).

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                       k3s cluster (3 nodes)                         │
│                                                                     │
│  ┌──── DaemonSet: homelab-stats:v2 ────┐    ┌── Postgres pod ──┐   │
│  │  app.py  (public dashboard, /)     │◄──►│  postgres-16     │   │
│  │  fleet.py (this system, /fleet)    │    │  PVC on NFS      │   │
│  │  fleet_*.html, fleet_static/       │    └──────────────────┘   │
│  │  agent_dist/ (binaries + tar)      │                            │
│  └─────────────────────────────────────┘                            │
│              ▲                                                      │
│              │ via Service homelab-stats-lb                         │
└──────────────┼──────────────────────────────────────────────────────┘
               │
        MetalLB │  <LAN_VIP>   ◄──── agents (LAN)
               │                   ◄──── iPhone app (LAN / Tailscale)
               │
        NPM    │  https://stats.milescoviello.com  (public fallback)
               │
        ──────┴───── traefik (<INGRESS_IP>)  ◄── public dashboard
```

**Agents** push to whichever ingress works first. Each agent caches the
last-working server URL and prefers it next time. State (host_uuid,
api_key) lives in `/var/lib/fleet-agent/state.json` on the host.

**Auth**: three secrets share the same K8s `homelab-stats-secrets`:

| Key in secret                  | Used by                       |
|---------------------------------|-------------------------------|
| `fleet-admin-token-hash`        | server: validates admin tokens|
| `fleet-bootstrap-token-hash`    | server: validates bootstrap   |
| `fleet-bootstrap-token`         | agents: register once         |

The admin token is never on disk anywhere except the K8s secret (hash
only) and a password manager. Each agent registers with the bootstrap
token and is given its own long-lived API key.

---

## Repo layout

```
app.py                  existing public-dashboard FastAPI app
fleet.py                fleet API routes
fleet_store.py          schema and database access
fleet_auth.py           admin, bootstrap and host tokens
fleet_metrics.py        metric extraction from samples
fleet_gate.py           login for requests from the internet
fleet_jobs.py           alert engine and retention loop
fleet_rollups.py        5 min and 1 h rollups, history
fleet_floorplans.py     floorplans and their images
floorplan_image.py      image type and size checks
fleet_series.py         sums and counts per time bucket
fleet_pages.py          web pages and static files
fleet.html              admin host grid
fleet_host.html         per-host detail + history charts
fleet_map.html          topology / geo / floorplan toggle
fleet_alerts.html       alerts table
fleet_rules.html        alert-rule editor
fleet_login.html        token entry
fleet_static/
  fleet.css             dark theme, panels, pills
  fleet.js              shared client (auth, fetch, fmt)
Dockerfile              homelab-stats container, now copies fleet_*
k8s.local.yml           DaemonSet manifest (older; live state is patched)
agent/
  go.mod
  main.go               register + push loop + state persistence
  collect.go            common types
  collect_linux.go      /proc, /sys, nvidia-smi, zpool, smartctl, ...
  collect_windows.go    powershell + nvidia-smi
  collect_darwin.go     sysctl + pmset
  build.sh              cross-compile all 7 targets
  install.sh            systemd, OpenRC and launchd installer
  Dockerfile            container image for TrueNAS
  truenas-compose.yml   ready-to-paste TrueNAS Custom App
  TRUENAS.md            TrueNAS-specific walkthrough
  dist/                 cross-compiled binaries (gitignored)
  fleet-agent-0.1.0.tar Docker image for TrueNAS (gitignored)
agent_dist/             same binaries, but baked into the container
                        image so they're downloadable from
                        /api/fleet/v1/agent/<name>
Fleet/                  SwiftUI iOS app (xtool-based SPM project)
  Package.swift
  xtool.yml             bundleID: com.milescoviello.Fleet
  README.md             user-facing build instructions
  Sources/Fleet/
    FleetApp.swift      @main, tab view, root
    Theme.swift         color palette + panel modifier
    Models.swift        Host / Sample / Alert / History codables
    Session.swift       token + server URLs (UserDefaults)
    Network.swift       failover client (last-working → primary → fallback)
    FleetStore.swift    polling loop, local-notification dispatch
    LoginView.swift     admin token entry
    DashboardView.swift host grid + sort + search
    HostDetailView.swift live + history (Swift Charts)
    MapView.swift       3-mode map
    AlertsView.swift    open + cleared
    SettingsView.swift  servers, status, sign out
```

---

## Endpoints (admin-bearer-token, except register/ingest/agent)

| Method | Path                                            | Auth          | Notes                                |
|--------|-------------------------------------------------|---------------|--------------------------------------|
| GET    | `/api/fleet/v1/status`                          | admin         | basic counts                         |
| POST   | `/api/fleet/v1/register`                        | bootstrap     | issues per-host api_key              |
| POST   | `/api/fleet/v1/ingest`                          | host key      | agent push                           |
| GET    | `/api/fleet/v1/hosts`                           | admin         | list hosts with latest sample        |
| GET    | `/api/fleet/v1/hosts/{id}`                      | admin         | single host                          |
| PATCH  | `/api/fleet/v1/hosts/{id}`                      | admin         | edit display_name, tags, lat/lon, ...|
| DELETE | `/api/fleet/v1/hosts/{id}`                      | admin         | remove host + samples                |
| GET    | `/api/fleet/v1/hosts/{id}/history?window=...`   | admin         | bucketed metrics; window=hour,day,week,month,quarter |
| GET    | `/api/fleet/v1/alerts?include_cleared=...`      | admin         | alert feed                           |
| GET    | `/api/fleet/v1/alert-rules`                     | admin         | list rules                           |
| POST   | `/api/fleet/v1/alert-rules`                     | admin         | new rule                             |
| PATCH  | `/api/fleet/v1/alert-rules/{id}`                | admin         | update                               |
| DELETE | `/api/fleet/v1/alert-rules/{id}`                | admin         | delete                               |
| GET    | `/api/fleet/v1/topology`                        | admin         | nodes + edges                        |
| POST   | `/api/fleet/v1/topology/edges`                  | admin         | add edge                             |
| DELETE | `/api/fleet/v1/topology/edges/{id}`             | admin         | remove edge                          |
| GET    | `/api/fleet/v1/floorplans` / POST               | admin         | floorplan metadata                   |
| PUT    | `/api/fleet/v1/floorplans/{id}/image?width=&height=` | admin    | background image, PNG, JPEG or WebP, up to 10 MB |
| GET    | `/api/fleet/v1/floorplans/{id}/image`           | admin         | the image                            |
| GET    | `/api/fleet/v1/export.csv?host_id=&window=`     | admin         | CSV export                           |
| GET    | `/api/fleet/v1/agent/{name}`                    | **public**    | download agent binary / install.sh   |

Static + page routes (admin token via localStorage):

| Path                | What                              |
|---------------------|-----------------------------------|
| `/fleet/login`      | token entry                       |
| `/fleet`            | host grid                         |
| `/fleet/host/{id}`  | per-host detail                   |
| `/fleet/map`        | three-mode map                    |
| `/fleet/alerts`     | alerts                            |
| `/fleet/rules`      | alert-rule editor                 |
| `/fleet/static/...` | css/js                            |

---

## Reaching the service

- **LAN VIP**: `http://<LAN_VIP>` — MetalLB on Service `homelab-stats-lb`. This is the canonical address for both agents and the iOS app inside the house.
- **NodePort**: `http://<NODE_IP>:30081` (any node) — works without going through MetalLB, single-node fallback.
- **Public**: `https://stats.milescoviello.com` — the public dashboard, and `POST /api/fleet/v1/ingest` for agents away from the LAN. Everything else under `/fleet` and `/api/fleet` needs a login first.

### Login from the internet

`fleet_gate.py` asks an Authelia server about the visitor's session before a request from the internet reaches the
fleet pages or API. The admin token is still needed after that. A request counts as coming from the internet when it
carries Cloudflare's `cf-ray` header or names the public host; the LAN VIP and the NodePort are not asked.

| Variable                | Example                                             |
|-------------------------|-----------------------------------------------------|
| `FLEET_AUTH_VERIFY_URL` | `https://auth.example.com/api/authz/auth-request`   |
| `FLEET_AUTH_LOGIN_URL`  | `https://auth.example.com/`                         |
| `FLEET_PUBLIC_ORIGIN`   | `https://stats.example.com`                         |
| `FLEET_AUTH_COOKIE`     | `authelia_session` (the default)                    |

Set the first three together. With none set, the fleet pages and API are refused to the internet and served on the
LAN. New agents register over the LAN or a VPN; after that they push from anywhere.

---

## Default alert rules

Seeded on first start. Edit them at `/fleet/rules`.

| Rule              | Metric                  | Op  | Threshold | Duration | Severity   |
|-------------------|-------------------------|-----|-----------|----------|------------|
| Host down         | host_down               | gt  | 0         | 0        | critical   |
| CPU > 90%         | cpu.pct                 | gt  | 90        | 5 min    | warning    |
| Memory > 90%      | mem.pct                 | gt  | 90        | 5 min    | warning    |
| Disk > 85% on /   | disk_root.pct           | gt  | 85        | 5 min    | warning    |
| CPU temp > 90 C   | cpu.temp                | gt  | 90        | 1 min    | critical   |
| GPU temp > 90 C   | gpu.temp_max            | gt  | 90        | 1 min    | warning    |
| ZFS degraded      | zfs.degraded            | gt  | 0         | 1 min    | critical   |
| Battery low       | battery.pct_on_battery  | lt  | 15        | 1 min    | warning    |

More can be added in the UI; the metric path is dotted dig into the
sample JSON (`cpu.pct`, `mem.pct`, `cpu.temp`, …) plus a few computed
ones (`gpu.temp_max`, `gpu.util_max`, `disk_root.pct`, `zfs.degraded`,
`battery.pct_on_battery`, `host_down`).

---

## Installing the agent on a new host

### Linux (systemd or OpenRC)

From the laptop:

```bash
scp agent/install.sh \
    agent/dist/fleet-agent-linux-amd64 \
    user@host:/tmp/

ssh user@host 'sudo /tmp/install.sh \
    --server http://<LAN_VIP> \
    --fallback https://stats.milescoviello.com \
    --bootstrap "<BOOTSTRAP_TOKEN>" \
    --tags "tag1,tag2" \
    --display-name "Friendly Name" \
    --bin-path /tmp/fleet-agent-linux-amd64'
```

Arch-specific binaries are in `agent/dist/`:
- `fleet-agent-linux-amd64`  – Intel/AMD 64-bit
- `fleet-agent-linux-arm64`  – aarch64 (RPi 4/5 etc)
- `fleet-agent-linux-386`    – T30 ThinkPad and other i686
- `fleet-agent-linux-arm`    – armv7

The installer auto-detects systemd vs OpenRC. After a successful
registration it strips the bootstrap token from `/etc/fleet-agent.env`.

### Windows

```powershell
# copy fleet-agent-windows-amd64.exe to C:\Program Files\FleetAgent\
# create a Windows Service:
New-Service -Name FleetAgent `
            -BinaryPathName 'C:\Program Files\FleetAgent\fleet-agent.exe' `
            -StartupType Automatic
# set the env vars (FLEET_SERVER, FLEET_BOOTSTRAP_TOKEN, etc.) via
# `setx /M FLEET_SERVER http://<LAN_VIP>`
Start-Service FleetAgent
```

### TrueNAS

Read-only `/usr/local/bin`, so use the Docker route:

1. `scp agent/fleet-agent-0.1.0.tar truenas_admin@<TRUENAS_HOST>:/mnt/ssd-pool/apps/fleet-agent/image.tar`
2. In the TrueNAS shell: `docker load -i /mnt/ssd-pool/apps/fleet-agent/image.tar`
3. In the web UI: Apps → Discover → Custom App → paste `agent/truenas-compose.yml`.

Full walkthrough: `agent/TRUENAS.md`.

### macOS

The same `install.sh`, with `--bin-path .../dist/fleet-agent-darwin-arm64` (or `-amd64` for Intel Macs). It installs a
launchd daemon, `/Library/LaunchDaemons/com.milescoviello.fleet-agent.plist`, that starts at boot and after a crash.
Settings are in `/etc/fleet-agent.env`, readable by root only, and the log is `/var/log/fleet-agent.log`.

---

## Building the iPhone app

Pre-installed on the laptop:
- Swift 6.3.1 via `swiftly` at `~/.local/share/swiftly/`
- `xtool` 1.16.1 at `/usr/local/bin/xtool`
- `libxml2.so.2` compat symlink at `~/.local/lib/swift-compat/`
  (Gentoo ships libxml2.so.16; Swift needs the older soname)

Once, Apple-gated:

1. **Download Xcode 26.0.1 .xip** from
   <https://download.developer.apple.com/Developer_Tools/Xcode_26.0.1/Xcode_26.0.1_Apple_silicon.xip>
   in a browser. Apple ID auth required.
2. **Run xtool setup** in a normal terminal (not a non-interactive shell, which
   has epoll restrictions that crash xtool):
   ```
   cd Fleet
   . ~/.local/share/swiftly/env.sh
   xtool setup
   # choose option 1 (password auth, free Apple ID)
   # a throwaway Apple ID works
   # point at a downloaded Xcode.xip
   ```
   This extracts the iOS SDK into `swift sdk list` (takes ~10 minutes).
3. **Plug in the iPhone** over USB. Install `usbmuxd` + `libimobiledevice`:
   ```
   sudo emerge net-libs/libimobiledevice app-pda/usbmuxd
   sudo rc-service usbmuxd start
   ```
4. **Build + install**:
   ```
   cd Fleet
   xtool dev
   ```
   This builds the SPM project for `arm64-apple-ios`, signs the IPA with
   the dev cert, and installs to the connected device. Re-run `xtool
   dev` after edits.

Free Apple Developer cert means the app expires after 7 days. Run `xtool
dev` again any time to refresh.

The app stores its admin token + server URLs in UserDefaults on the
device. Server defaults match `<LAN_VIP>` and `stats.milescoviello.com`.

---

## Deploying TrueNAS-specific compose

See `agent/TRUENAS.md` for the canonical steps. Fill in
`FLEET_BOOTSTRAP_TOKEN` in `agent/truenas-compose.yml` from the
password manager (a pre-filled copy lives untracked at
`agent/truenas-compose.local.yml`), and update the pool path when the
pool is not `ssd-pool`.

---

## Operational reference

### Generate fresh tokens

```bash
python3 -c "
import secrets, hashlib
t = secrets.token_urlsafe(32)
print('ADMIN_TOKEN  ', t)
print('ADMIN_HASH   ', hashlib.sha256(t.encode()).hexdigest())
b = secrets.token_urlsafe(24)
print('BOOTSTRAP    ', b)
print('BOOTSTRAP_H  ', hashlib.sha256(b.encode()).hexdigest())
"
```

### Rotate the admin or bootstrap token

```bash
# update the secret
ssh user@<NODE_IP> "sudo kubectl patch secret homelab-stats-secrets \
    --type=merge -p '{\"stringData\":{\"fleet-admin-token-hash\":\"<NEW_HASH>\"}}'"
# restart the DaemonSet to reread the secret
ssh user@<NODE_IP> "sudo kubectl rollout restart ds/homelab-stats"
```

Bootstrap is the same with key `fleet-bootstrap-token-hash` (and
`fleet-bootstrap-token` when the plain token should be reachable via
`/api/fleet/v1/admin/issue-bootstrap`).

### Rebuild the container after editing the server, pages or agent

```bash
# 1. push source to <BUILD_HOST>
rsync -az --delete --exclude='.git' --exclude='*.sqlite-bak' --exclude='__pycache__' \
    ./ user@<BUILD_HOST>:/tmp/Stats-build/

# 2. build the image on <BUILD_HOST>
ssh user@<BUILD_HOST> \
    'cd /tmp/Stats-build && sudo docker build -t homelab-stats:v3 .'

# 3. save + distribute
ssh user@<BUILD_HOST> 'sudo docker save -o /tmp/homelab-stats-v3.tar homelab-stats:v3 && sudo chmod 644 /tmp/homelab-stats-v3.tar'
scp user@<BUILD_HOST>:/tmp/homelab-stats-v3.tar /tmp/
for n in <NODE1_IP> <NODE2_IP> <NODE3_IP>; do
    scp /tmp/homelab-stats-v3.tar user@$n:/tmp/
    ssh user@$n "sudo k3s ctr images import /tmp/homelab-stats-v3.tar"
done

# 4. point the DaemonSet at the new tag and roll
ssh user@<NODE_IP> "sudo kubectl set image ds/homelab-stats homelab-stats=homelab-stats:v3"
ssh user@<NODE_IP> "sudo kubectl rollout status ds/homelab-stats"
```

### Add a new alert rule (without using the UI)

```bash
curl -X POST -H "Authorization: Bearer $FLEET_ADMIN_TOKEN" \
     -H "Content-Type: application/json" \
     http://<LAN_VIP>/api/fleet/v1/alert-rules -d '{
       "name": "Loadavg > 8 on k3s",
       "host_filter": "tag:k3s",
       "metric": "cpu.load1",
       "op": "gt",
       "threshold": 8,
       "duration_s": 120,
       "severity": "warning"
     }'
```

`host_filter` values: `all`, `tag:<tag>`, or a literal `host_uuid` /
`hostname`.

### Retention

Raw samples drop after 7 days (`FLEET_SAMPLE_RETENTION_RAW`, seconds). Every 5 minutes one of the servers rolls new
samples up into 5-minute rollups, kept as long as the samples, and those into 1-hour rollups, kept 90 days
(`FLEET_SAMPLE_RETENTION_ROLLUP`). History reads rollups where they exist and raw samples for the newest buckets, so
the 7-day view no longer reads every sample. The CSV export gives raw samples up to the raw retention and rolled-up
points beyond it.

---

## References

- Public dashboard: `https://stats.milescoviello.com` — unchanged by the fleet subsystem.
- Admin and bootstrap tokens live in the password manager and the
  `homelab-stats-secrets` K8s secret (hashes only server-side). Nothing
  in this repo contains a usable token.
