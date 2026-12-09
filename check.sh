#!/bin/bash
# Compile the server, vet and build the agent for every OS it ships to, and refuse private
# addresses or home paths outside the documented example range. Run before every push.
set -euo pipefail
cd "$(dirname "$0")"
python3 -m py_compile app.py fleet.py
(cd agent && go vet ./... && for os in linux windows darwin; do GOOS=$os GOARCH=amd64 go build -o /dev/null .; done)
if git grep -nE '192\.168\.[0-9]+\.[1-9]|/home/[a-z]+/' -- . ':!check.sh' ':!Fleet/Sources/Fleet/Argus.swift' ':!Fleet/Sources/Fleet/Sections.swift'; then
    echo "check: private address or home path" >&2; exit 1
fi
echo "check: ok"
