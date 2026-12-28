---
id: T17
title: status --watch terminal view
status: ready
depends: T12
delegation: worker
wave: 3
---
## Goal
`vramsched status --watch` is a lightweight 1-second terminal view of GPUs/RAM/models/modes/leases, so an
operator can watch a k8s_pod cold-start or an eviction without spamming `status`.

## Decisions
- D17. Read `docs/plan/decisions.md` row D17 and the watch transcript in `docs/plan/architecture.md` (match layout).
- Flags on the existing `status` FlagSet: `--watch` (bool), `--interval` (duration, default 1s, min 100ms —
  smaller → error exit 2). Reuse `--scheduler`, `--token`, `--timeout`.
- Each tick fetches `GET /status`, `/debug/telemetry`, `/api/v1/modes`, `/v1/leases` (bearer token on all).
  Decode into minimal local structs in watch.go (`watchData`): status {demo optional bool, models[] {id, state,
  gpu, vram_required_mb, in_flight, queued, transition, transition_started_at}}, telemetry {gpus[] {index, name,
  vram_total_mb, vram_used_mb, vram_free_mb}, mem_total_mb, mem_available_mb}, modes[] {name, alias, active_option,
  switching, switching_to, switching_phase, switching_elapsed_seconds, eta_seconds}, leases[] {id, gpu, vram_mb,
  expires_at}. The demo badge renders only when /status `demo` is present and true (T18 adds the field; absent →
  no badge — no dependency on T18).
  Partial failures: render the panels that succeeded + one error line; keep polling. 401 → print a clear
  "admin token required (--token / VRAMSCHED_ADMIN_TOKEN)" line and keep polling at the interval (no storm).
- Rendering in new `cmd/scheduler/watch.go`: pure function `renderWatch(w io.Writer, data watchData, tty bool, color bool)`.
  - TTY detection: `os.Stdout.Stat()` ModeCharDevice (no x/term dep). TTY → `\x1b[H\x1b[2J` home+clear each tick;
    non-TTY → plain sequential blocks, no escape codes. `NO_COLOR` env (any value) or non-TTY disables color.
  - Panels: header (url, clock, demo badge), per-GPU ASCII bar (20 cells, used/total + lease-reserved segment),
    RAM MemAvailable bar, model table (name/state/gpu/vram/in-flight/queued/transition+elapsed), modes line
    (active option; switching → phase/elapsed/eta when the optional fields are present), leases line
    (id/gpu/vram/expiry). Colors: Active green, Starting yellow, SleepingL1/L2 blue, Stopping yellow,
    Unloaded grey, errors red.
  - Per-GPU lease-reserved segment: compute from the /v1/leases list — a lease with gpu "", "all" or "__all__"
    counts on EVERY GPU bar; "0,1" counts on each member GPU (same semantics as lease.ActiveByGPU). Sum per GPU,
    clip to the bar's remaining cells. Bars must never divide by zero (total 0 → empty bar + "no telemetry").
- Ctrl-C (SIGINT) exits 0 with a clean newline. No `top` alias.

## Owns
- `cmd/scheduler/main.go`
- `cmd/scheduler/watch.go` (new)
- `cmd/scheduler/watch_test.go` (new)

## Touches
- `cmd/scheduler/main.go`: only the status FlagSet + runStatus dispatch into the watch loop; do not restructure
  other subcommands (T12 already landed version/demo/init).

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./cmd/scheduler -run 'TestWatch|TestRenderWatch' -v`
- Tests: name them `TestWatch*` / `TestRenderWatch*` (the proof regex matches those prefixes). renderWatch
  golden-ish assertions (contains GPU name, bar cells, model state, lease id; no ANSI when tty=false or NO_COLOR;
  ANSI home+clear when tty=true); zero-total safety; interval validation; fetch-error line rendered while other
  panels survive (httptest server returning partial failures); host-wide + multi-GPU lease bar mapping; demo
  badge absent when /status has no demo field.

## Orchestrator checks
- Orchestrator: live `status --watch` against `serve --demo` in a herdr pane during a mode switch; verify redraw.
## Out of scope
- UI (T18), lease creation, any daemon-side change.
