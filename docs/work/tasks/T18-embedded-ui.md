---
id: T18
title: Embedded /ui live dashboard
status: ready
depends: T15 T16
delegation: worker
wave: 4
artifact: visual
---
## Goal
Anyone can open `http://host:8080/ui` on a laptop or phone and see live per-GPU VRAM + RAM bars, model state
pills, active leases, and switch modes with one click — served from the binary, no Node build, no CDN.

## Decisions
- D16 + D25.8 (demo flag moved here from T15). Read `docs/plan/decisions.md` rows D16/D25 and **the wireframe
  `docs/plan/wireframes/ui.html`** — screens S1–S4 and pins 1–15 are the contract (layout, states, empty/error/auth
  states, phone behavior, switching progress).
- **Demo status flag** (small backend piece, D25.8): `proxy.Options.Demo bool`, the matching `Proxy` struct
  field + assignment in `New`, and `handleStatus` adds `"demo": true` only when set; `app.Build` passes `cfg.Demo`
  (T11 field, set by T12's DemoConfig). ~35 lines total across proxy.go/app.go.
- New package `internal/proxy/ui`: `ui.go` with `//go:embed index.html` + `RegisterRoutes(mux *http.ServeMux)`
  serving `GET /ui` and `GET /ui/` (200, `text/html; charset=utf-8`, the embedded file). The HTML is a PUBLIC
  static asset (no data, no token); every data/control call it makes is admin-scoped by the existing middleware.
  proxy.go: one call to `ui.RegisterRoutes(mux)` in Handler() — nothing else in proxy.go.
- `index.html`: ONE self-contained file, inline CSS/JS, system font stack, zero external requests. Root element
  carries `id="vramsched-ui"` (the Go test asserts this exact marker).
  - Poll `GET /status`, `/debug/telemetry`, `/api/v1/modes`, `/v1/leases` every 2s (Promise.allSettled; partial
    failure → banner + keep last-good data greyed with timestamp). Pause when `document.hidden`; manual
    pause/refresh buttons; back off to 5s while unauthenticated.
  - Auth: on any 401 show the token prompt (wireframe S3 pin 11); token in `sessionStorage` key
    `vramsched_admin_token` ONLY (never localStorage, never URL, never in the HTML); `Authorization: Bearer`
    on every fetch; "clear token" removes it. Controls disabled while unreachable/unauthenticated.
  - Panels per wireframe: GPU bars (solid used + hatched lease-reserved overlay + free), MemAvailable/MemTotal
    bar (never MemFree), model table (state pills Active/Starting/SleepingL1/L2/Unloaded colors, in-flight,
    queued, transition+elapsed, wake/sleep/unload buttons POSTing `/api/v1/models/{id}/{action}`, disabled
    during transitions, `confirm()` before unload), mode cards (active ✓, option buttons incl. off,
    `confirm()` before switch, POST `/api/v1/modes/{name}` `{option}`; switching banner with
    phase/elapsed/ETA from the OPTIONAL fields `switching_phase`, `switching_elapsed_seconds`,
    `switching_phase_elapsed_seconds`, `eta_seconds`, `wake_benchmark` — absent → plain "switching…", no
    benchmark → "ETA unknown", never invent numbers; buttons locked while switching), lease table
    (id/gpu/vram/expiry countdown, delete with confirm → DELETE `/v1/leases/{id}`).
  - Header: daemon URL, updated clock, live/paused dot, `demo` badge when /status `demo:true`, theme toggle
    (default `prefers-color-scheme`, persisted in sessionStorage), pause/refresh/token buttons.
  - Empty states (S3 pin 13): gpu:none note + RAM bar still shown; "no active leases"; "no modes configured".
    Error banners show `error.message` from failed POSTs inline.
  - Responsive: single column <640px, order header→GPUs→modes→models→leases, touch targets ≥40px, no
    horizontal scroll at 400px. Dark + light themes both complete.
- Tests: `internal/proxy/ui_test.go` is **package proxy** (lives in internal/proxy/, matches `go test
  ./internal/proxy`); name them `TestUI*`. `GET /ui` and `/ui/` → 200 text/html containing `id="vramsched-ui"`;
  HTML contains no daemon data/token; data routes keep admin scope (401 without token when auth set); /status
  demo flag on/off via Options.Demo.

## Owns
- `internal/proxy/ui/ui.go` (new)
- `internal/proxy/ui/index.html` (new)
- `internal/proxy/ui_test.go` (new)

## Touches
- `internal/proxy/proxy.go`: ONLY the `ui.RegisterRoutes(mux)` call in Handler(), `Options.Demo` field, the
  `Proxy.demo` struct field + its assignment in New, and the `"demo": true` addition in handleStatus.
- `internal/app/app.go`: ONLY the `Demo: cfg.Demo` line in the proxy.Options construction (T15 wired the interval,
  T16 the queue depth).

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestUI' -v`
- proof: `grep -c "localStorage" internal/proxy/ui/index.html; test $? -eq 1` (no localStorage anywhere)

## Orchestrator checks
- Orchestrator: browser checks via chrome-devtools against live `serve --demo` — desktop + 400px, both themes,
  mode switch with confirm, token prompt with admin auth enabled, empty states.
- Human: screenshots at desktop + 400px in both themes, attached to the review artifact.
## Out of scope
- Lease creation UI, reload button (not v3), any daemon API change, screenshots in docs (T21 references them).
