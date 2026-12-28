# Scope: vramsched v3 — First-Run Experience & Adoption

| Feature | Must / Should / Could / Won't | Release | Story ids |
|---|---|---|---|
| Land pending mode-ETA + OpenWebUI work (PR #8) | Must (done, open PR) | v0.3.0 | S0 |
| `serve --demo` zero-config boot | Must | v0.3.0 | S1 |
| `vramsched init` hardware-probed config | Must | v0.3.0 | S1 |
| `vramsched version` + GoReleaser binaries | Must | v0.3.0 | S1 |
| Embedded `/ui` dashboard | Must | v0.3.0 | S2 |
| `status --watch` | Must | v0.3.0 | S2 |
| `templates:` model defaults | Must | v0.3.0 | S3 |
| Hot reload (SIGHUP + admin endpoint, safe subset) | Must | v0.3.0 | S3 |
| SSE keepalive while waking | Must | v0.3.0 | S4 |
| Blocker-naming OpenAI error details | Must | v0.3.0 | S4 |
| README split + docs/ deep dives | Must | v0.3.0 | S5 |
| docker-compose quickstart | Must | v0.3.0 | S5 |
| Repo AGENTS.md / .orchestra config / lessons | Must | v0.3.0 | S5 |
| LICENSE file (MIT recommended) | Could — owner's call | v0.3.0 | S5 |
| Windows binaries | Won't (D15) | — | — |
| `top` alias command | Won't (D17: --watch only) | — | — |
| Live engine/endpoint hot-swap | Won't (D19 safe subset) | — | — |
| UI framework / Node build | Won't (D16) | — | — |
| node-agent SIGHUP reload | Won't v3 (DaemonSet restarts; scheduler only, D19) | — | — |

## MVP cut line
A stranger downloads a release binary (or `go install`), runs `vramsched serve --demo`, and within 30 seconds
streams tokens, watches `/status`, switches modes from a phone browser at `/ui` — zero YAML, zero cluster.

## Release slices
1. **v0.3.0 (this phase):** everything Must above; tag + GoReleaser release after all waves land.
2. **Next (not planned here):** node-agent reload, UI lease creation, Windows, LICENSE-driven packaging (brew/scoop).

## Stories
- **S0** Owner: pending work landed as PR #8, reviewed + race-tested.
- **S1** New user: one-command demo; `init` writes a config that passes doctor on my host; `version` tells me what I installed; binaries on Releases.
- **S2** Operator: live GPU/RAM/model/lease/mode view in a browser (phone) and in the terminal (`--watch`), one-click mode switch with progress/ETA.
- **S3** Config author: shared templates cut boilerplate; alias/TTL tweaks and new models apply without restarting or killing streams/leases.
- **S4** SDK client: a 3-minute k8s_pod wake never drops my streaming connection; errors tell me which lease/model/mode blocks me.
- **S5** GitHub visitor: README skim < 1 screen; deep dives in docs/; docker compose up works single-node.
