# Brief — vramsched v3: First-Run Experience & Adoption

## What this phase is

The user (repo owner) received adoption feedback and wants vramsched to be installable and tryable by strangers
without a Go toolchain, a k3s cluster, or YAML editing — plus a live UI, less config boilerplate, restart-free
tuning, and long-wake client UX hardening. Five request areas, verbatim intent:

1. **First-run**: `serve --demo` (in-memory 2-model mock config, zero YAML), `vramsched init` (probe GPUs/RAM via
   `internal/telemetry`, emit a working `config.yaml`), GoReleaser static Linux/macOS binaries + `vramsched version`.
2. **Live surface**: embedded single-file `/ui` dashboard (embed.FS, vanilla HTML/CSS/JS, no Node build) showing
   per-GPU VRAM + MemAvailable bars, leases, mode switching, model state pills; `status --watch` 1s terminal view.
3. **Config ergonomics**: `templates:` shared model defaults (k8s_pod/process boilerplate), hot config reload via
   SIGHUP + `POST /api/v1/admin/reload` without killing streams or leases.
4. **Long-wake client UX**: SSE comment-frame keepalives (`: waking model...`) every 5s while queued/waking for
   `stream:true`; OpenAI-format error payloads for 409/503/429/insufficient_capacity that name the blocker.
5. **Docs**: README typo check, split README into `docs/` deep dives (k8s-pod, modes, langfuse-vela,
   config-reference), root README = problem → diagram → 30s quickstart → features; a short docker-compose quickstart.

## Measured facts (verified 2026-12-28, branch feat/pi-multi-target-modes @ 1d44881 + dirty tree)

- Floorplan map exists at `floorplan/` (not committed): 49 code files, 17k LOC Go + pi TS extension + OpenWebUI
  Python; all subsystems named and described; served at http://127.0.0.1:4378.
- **README line 1 already reads `# vramsched`** — the reported "ramsched" typo does not exist in the working tree
  or origin/main; nothing to fix (will re-verify during the docs task).
- **Uncommitted work in the tree** (previous session, coherent, `go build` + `go vet` + `go test -race ./...` all
  pass): mode-switch progress/ETA (`switching_phase`, `switching_since`, elapsed, `wake_benchmark` rolling 8-sample
  average, ETA in status + `mode_switching` 503 `error.details`) across `internal/manager/fsm.go`,
  `internal/proxy/modes.go`, `internal/proxy/leases.go` (+`writeAPIErrorDetails`), `modes_test.go`, README; plus
  untracked `integrations/openwebui/` (installer + command pipe + filter, has `__pycache__` to ignore).
- Rich OpenAI errors **partially exist**: `writeAPIError(Details)` emits `{error:{message,type,code,param,details}}`;
  429 queue-full has `Retry-After: 5`; `mode_switching` 503 carries details (uncommitted); 409 inactive-option and
  `insufficient_capacity` 503 exist but do **not** name blockers (lease holders, pinned models, active option).
- **No SSE keepalive today**: `handleModelRequest` blocks in `manager.Acquire` before any bytes are written;
  `FlushInterval: -1` only applies once upstream proxying starts. Long wakes (k8s_pod `startup_timeout: 3m`) write
  nothing until the first upstream byte.
- CLI is flag-based (`cmd/scheduler/main.go`, 587 lines): serve/doctor/status/lease/model/mode; no `version`,
  `init`, `--demo`, `--watch`. No ldflags version var. CI (`.github/workflows/ci.yml`) = vet + race tests + build +
  GHCR image on tags; **no GoReleaser, no binary releases**.
- Config: strict YAML (`KnownFields(true)`), ~990 lines, no `templates:`, no reload path; `app.Build` constructs
  everything once; SIGHUP is not handled (only SIGINT/SIGTERM shutdown).
- All APIs the UI needs exist: `/status`, `/debug/telemetry`, `/api/v1/modes` (GET/POST),
  `/api/v1/models/{id}/wake|sleep|unload`, `/v1/leases` CRUD — all admin-scoped when `server.auth.admin_token_env`
  is set; open when unset (local-dev default, decision D10).
- `internal/telemetry` already probes NVIDIA/AMD/MemAvailable with `Options` injectable paths — reusable by `init`.
- Mock driver already serves OpenAI-compatible chat + SSE with configurable delays — reusable by `--demo`.
- No repo AGENTS.md/CLAUDE.md, no `.orchestra/config.env`, no lessons file yet (v2 board T01–T09 all done).
- Health check caveat: floorplan's endpoint sign-in check found **no routes to check** (scanner doesn't parse
  Go 1.22 `mux.HandleFunc("GET /path")` patterns); auth posture above comes from reading `internal/proxy/auth.go`
  directly, not from the automated check. No secrets in code (71 files read).

## Who uses it / what "working" means

- Audience: homelab / single-node GPU owners and small k3s clusters; strangers from GitHub evaluating the tool.
- Working = `curl -L install | sh`-style binary or `go install`, then **one command** (`vramsched serve --demo`)
  yields a streaming OpenAI endpoint + status + UI with zero edits; `init` produces a config that passes `doctor`
  on the actual host; a phone browser can switch the A4500 mode; a 3-minute k8s_pod wake no longer drops SDK/proxy
  connections; README skim path < 1 screen.

## Constraints

- Go stdlib-only ethos: no client-go, no Node build step, no new heavy deps (GoReleaser is CI-side only).
- Workers implement settled specs only; hot reload and SSE semantics are orchestrator-designed (sensitive).
- Never break existing config files (strict schema additions must be optional), never kill in-flight streams.
- Race tests must pass with the gcc-wrapper PATH noted in BOARD.md (malunggay-ai).

## Open questions for the owner (round 1, with recommendations)

See the checkpoint message: pending-work landing, release matrix/tag, hot-reload scope, SSE error semantics.
