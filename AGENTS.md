# AGENTS.md

**Reread this file often and never drop a rule from it.** This repository is public: write everything (code,
comments, docs, commits, issues, PRs) as neutral project text for any reader. No personal names, private hosts or
IPs, tokens, local setup details, or "you" addressed to a maintainer. Live values use placeholders (`<LAN_VIP>`,
`<BUILD_HOST>`, `<NODE1_IP>`) or 192.0.2.x, and real copies stay in the git-ignored `*.local.yml` files.

A homelab monitoring stack: a public FastAPI + SSE dashboard, an auth-gated fleet subsystem, a Go agent and an iOS
app. See [README.md](README.md) and [FLEET.md](FLEET.md).

## Check before every push

`./check.sh` (Python compile, `go vet` and a build of the agent for Linux, Windows and macOS, no private addresses
or home paths) must pass. CI runs it on every PR. iOS app changes build with xtool (`Fleet/README.md`).

## Rules

- Public pages never expose real topology: hostnames pseudonymized, internal IPs stripped, visitor IPs masked
  server-side before any API response or SSE event.
- The public pod holds only what it needs: no privileges, read-only Proxmox token, a forced-command SSH key for
  temperatures, `get`/`list` on nodes and pods, and the egress NetworkPolicy. Widening any of these needs an issue.
- Nothing in the repo is a usable credential. Agent binaries are build artifacts and are never committed.
- No GZip middleware: it breaks SSE.
- Known gaps go in issues (milestone "Fleet backlog"), not in docs.

## Code

- Every function does what it says or fails with a clear error. No fake success, no silent fallback.
- Short functions and files, clear names, comments only where useful. No dead code. No TODOs: open an issue.

## GitHub workflow

- An issue for every task and bug. One branch per topic, one PR per branch with `Fixes #N`.
- Label every issue and PR (type, area, priority p0-p2) and put it in a milestone.
- Conventional Commits for commits and PR titles. PR body: What, Tested, checklist.
- Merge your own PR once CI passes and the diff review is clean.
- Docs change in the same commit as the code. Few, short markdown files; notes and logs go in the PR or issue.
- Author `milescoviello`. No emojis.
