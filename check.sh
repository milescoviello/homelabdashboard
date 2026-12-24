#!/bin/bash
# Private addresses are allowed only in the documented example range.
set -euo pipefail
cd "$(dirname "$0")"
python3 -m py_compile ./*.py
PYTHONPATH=. python3 -m unittest discover -s tests
(cd agent && go vet ./... && for os in linux windows darwin; do GOOS=$os GOARCH=amd64 go build -o /dev/null .; done)
if git grep -nE '192\.168\.[0-9]+\.[1-9]|/home/[a-z]+/' -- . ':!check.sh' ':!Fleet/Sources/Fleet/Argus.swift' ':!Fleet/Sources/Fleet/Sections.swift'; then
    echo "check: private address or home path" >&2; exit 1
fi
echo "check: ok"
