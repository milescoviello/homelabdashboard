#!/usr/bin/env bash
set -euo pipefail

SERVER=""
FALLBACK=""
BOOTSTRAP=""
TAGS=""
INTERVAL="30"
TAILSCALE_IP=""
DISPLAY_NAME=""
BIN_URL=""
BIN_PATH=""
DEFAULT_BASE_URL=""

usage() {
    cat <<EOF
fleet-agent installer for Linux (systemd, OpenRC) and macOS (launchd). Run as root:
  install.sh --server http://<SERVER> --bootstrap TOKEN --bin-path ./fleet-agent-<os>-<arch>

Required:
  --server URL            primary ingest server
  --bootstrap TOKEN       one-shot registration token (only on first install)

Optional:
  --fallback URL          fallback ingest server
  --tags csv,tags         comma-separated tags on this host
  --interval seconds      push interval (default 30, min 5)
  --tailscale-ip IP       advertised tailscale IP
  --display-name NAME     pretty name shown in the dashboard
  --bin-path PATH         local fleet-agent binary to install
  --bin-url URL           HTTP URL to fetch fleet-agent binary
  --base-url URL          fetch <base>/fleet-agent-<os>-<arch>
EOF
    exit 1
}

while [ $# -gt 0 ]; do
    case "$1" in
        --server) SERVER="$2"; shift 2 ;;
        --fallback) FALLBACK="$2"; shift 2 ;;
        --bootstrap) BOOTSTRAP="$2"; shift 2 ;;
        --tags) TAGS="$2"; shift 2 ;;
        --interval) INTERVAL="$2"; shift 2 ;;
        --tailscale-ip) TAILSCALE_IP="$2"; shift 2 ;;
        --display-name) DISPLAY_NAME="$2"; shift 2 ;;
        --bin-path) BIN_PATH="$2"; shift 2 ;;
        --bin-url) BIN_URL="$2"; shift 2 ;;
        --base-url) DEFAULT_BASE_URL="$2"; shift 2 ;;
        -h|--help) usage ;;
        *) echo "unknown option: $1" >&2; usage ;;
    esac
done

[ -z "$SERVER" ] && { echo "--server is required" >&2; exit 1; }

if [ "$(id -u)" -ne 0 ]; then
    echo "must run as root (sudo)" >&2
    exit 1
fi

case "$(uname -s)" in
    Linux) GOOS="linux" ;;
    Darwin) GOOS="darwin" ;;
    *) echo "unsupported system $(uname -s)" >&2; exit 1 ;;
esac
ARCH_RAW="$(uname -m)"
case "$ARCH_RAW" in
    x86_64|amd64) GOARCH="amd64" ;;
    aarch64|arm64) GOARCH="arm64" ;;
    i386|i686) GOARCH="386" ;;
    armv7l|armv6l) GOARCH="arm" ;;
    *) echo "unsupported arch $ARCH_RAW" >&2; exit 1 ;;
esac

DEST="/usr/local/bin/fleet-agent"
LAUNCHD_LABEL="com.milescoviello.fleet-agent"
LAUNCHD_PLIST="/Library/LaunchDaemons/$LAUNCHD_LABEL.plist"
mkdir -p "$(dirname "$DEST")"

if [ -n "$BIN_PATH" ]; then
    install -m 0755 "$BIN_PATH" "$DEST"
elif [ -n "$BIN_URL" ]; then
    echo "Downloading from $BIN_URL"
    curl -fsSL "$BIN_URL" -o "$DEST"
    chmod +x "$DEST"
elif [ -n "$DEFAULT_BASE_URL" ]; then
    URL="${DEFAULT_BASE_URL%/}/fleet-agent-${GOOS}-${GOARCH}"
    echo "Downloading from $URL"
    curl -fsSL "$URL" -o "$DEST"
    chmod +x "$DEST"
elif [ -x "$DEST" ]; then
    echo "Reusing existing $DEST (no --bin-path/--bin-url provided)"
else
    echo "no binary source provided (--bin-path, --bin-url, or --base-url required)" >&2
    exit 1
fi

"$DEST" --version || { echo "downloaded binary failed --version" >&2; exit 1; }

# Double quotes: OpenRC and launchd source this file, and systemd reads a single-quoted apostrophe differently.
ENV_FILE="/etc/fleet-agent.env"
quoted() { printf '"%s"' "$(printf '%s' "$1" | sed 's/[\\"$`]/\\&/g')"; }
{
    echo "FLEET_SERVER=$(quoted "$SERVER")"
    [ -n "$FALLBACK" ] && echo "FLEET_SERVER_FALLBACK=$(quoted "$FALLBACK")"
    [ -n "$TAGS" ] && echo "FLEET_TAGS=$(quoted "$TAGS")"
    [ -n "$INTERVAL" ] && echo "FLEET_INTERVAL=$(quoted "$INTERVAL")"
    [ -n "$TAILSCALE_IP" ] && echo "FLEET_TAILSCALE_IP=$(quoted "$TAILSCALE_IP")"
    [ -n "$DISPLAY_NAME" ] && echo "FLEET_DISPLAY_NAME=$(quoted "$DISPLAY_NAME")"
    [ -n "$BOOTSTRAP" ] && echo "FLEET_BOOTSTRAP_TOKEN=$(quoted "$BOOTSTRAP")"
} > "$ENV_FILE"
chmod 600 "$ENV_FILE"

install_systemd() {
    cat > /etc/systemd/system/fleet-agent.service <<'UNIT'
[Unit]
Description=Fleet agent — homelab-stats push collector
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=/etc/fleet-agent.env
ExecStart=/usr/local/bin/fleet-agent
Restart=always
RestartSec=10
NoNewPrivileges=true
ProtectSystem=full
ProtectHome=read-only
PrivateTmp=true

[Install]
WantedBy=multi-user.target
UNIT
    systemctl daemon-reload
    systemctl enable --now fleet-agent.service
    sleep 2
    systemctl status fleet-agent.service --no-pager | head -20 || true
}

install_openrc() {
    cat > /etc/init.d/fleet-agent <<'INITD'
#!/sbin/openrc-run

name="fleet-agent"
description="Fleet agent — homelab-stats push collector"
command="/usr/local/bin/fleet-agent"
command_background="yes"
pidfile="/run/fleet-agent.pid"
output_log="/var/log/fleet-agent.log"
error_log="/var/log/fleet-agent.log"

depend() {
    need net
    after firewall
}

start_pre() {
    [ -r /etc/fleet-agent.env ] || { eerror "Missing /etc/fleet-agent.env"; return 1; }
    set -a
    . /etc/fleet-agent.env
    set +a
    export FLEET_SERVER FLEET_SERVER_FALLBACK FLEET_TAGS FLEET_INTERVAL FLEET_TAILSCALE_IP FLEET_DISPLAY_NAME FLEET_BOOTSTRAP_TOKEN
}
INITD
    chmod +x /etc/init.d/fleet-agent
    rc-update add fleet-agent default
    rc-service fleet-agent restart
    sleep 2
    rc-service fleet-agent status || true
}

# launchd has no environment file, and the plist is readable by everyone, so the settings stay in $ENV_FILE.
install_launchd() {
    cat > "$LAUNCHD_PLIST" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key><string>$LAUNCHD_LABEL</string>
    <key>ProgramArguments</key>
    <array>
        <string>/bin/sh</string>
        <string>-c</string>
        <string>set -a; . $ENV_FILE; set +a; exec $DEST</string>
    </array>
    <key>RunAtLoad</key><true/>
    <key>KeepAlive</key><true/>
    <key>ThrottleInterval</key><integer>10</integer>
    <key>StandardOutPath</key><string>/var/log/fleet-agent.log</string>
    <key>StandardErrorPath</key><string>/var/log/fleet-agent.log</string>
</dict>
</plist>
PLIST
    chown root:wheel "$LAUNCHD_PLIST"
    chmod 644 "$LAUNCHD_PLIST"
    launchctl bootout "system/$LAUNCHD_LABEL" 2>/dev/null && sleep 2
    launchctl enable "system/$LAUNCHD_LABEL"
    launchctl bootstrap system "$LAUNCHD_PLIST"
}

if [ "$GOOS" = darwin ]; then
    INIT="launchd"
elif command -v systemctl >/dev/null 2>&1; then
    INIT="systemd"
elif command -v rc-service >/dev/null 2>&1; then
    INIT="openrc"
else
    echo "no supported init found (need systemd, OpenRC or launchd)" >&2
    exit 1
fi
"install_$INIT"

restart_agent() {
    case "$INIT" in
        launchd) launchctl kickstart -k "system/$LAUNCHD_LABEL" ;;
        systemd) systemctl restart fleet-agent.service ;;
        openrc) rc-service fleet-agent restart ;;
    esac
}

# Once registered, the agent has its own key in state.json and the bootstrap token need not stay on disk.
sleep 6
if grep -q api_key /var/lib/fleet-agent/state.json 2>/dev/null; then
    KEPT="$(grep -v '^FLEET_BOOTSTRAP_TOKEN=' "$ENV_FILE")"
    printf '%s\n' "$KEPT" > "$ENV_FILE"
    echo "bootstrap token stripped from $ENV_FILE (agent is registered)"
    restart_agent
fi

echo
echo "fleet-agent installed and started"
echo "  binary:  $DEST"
echo "  env:     $ENV_FILE"
echo "  state:   /var/lib/fleet-agent/state.json"
