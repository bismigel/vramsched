---
id: T23
title: Hot reload surface — endpoint, proxy map swap, mode reconcile, SIGHUP
status: ready
depends: T20 T17 T16
delegation: split
wave: 6
---
## Goal
Operators trigger reload via `POST /api/v1/admin/reload` (admin) or SIGHUP; the proxy's config-derived maps
swap atomically, modes reconcile safely, and the response (or log) names every conflict. In-flight SSE
streams keep streaming; leases stay held.

## Decisions
- D19 + D26. T20's `App.Reload`, typed errors, `ModeState` interface, `SetReloadSource`, `SetReloadHook` and
  T19's `config.Diff` are on the base. **Split task**: orchestrator proves the live stream+lease survival.
- `internal/proxy/reload.go` (new): `POST /api/v1/admin/reload` registered in Handler() with the SAME admin
  middleware as /status (`admin := p.requireAdminAuth`). Body ignored.
  **No app import (import cycle: app imports proxy).** Define proxy-owned contract types in reload.go:
  `type ReloadResult struct { Reloaded bool; Added, Removed, Updated []string; Unchanged int }` and
  `type ReloadError struct { Code, Message string; Conflicts []config.Conflict }` (config is a leaf package
  both import — no cycle). The handler calls an injected `p.reloadFn func(context.Context) (*ReloadResult,
  *ReloadError)` set via `Options.ReloadFn` (or a `SetReloadFn` setter). app.Build wires reloadFn: it calls
  App.Reload and maps the app typed errors to ReloadError codes (errors.As happens in app, which may import
  proxy). Handler response mapping:
  - success → 200 `{reloaded:true, added:[], removed:[], updated:[], unchanged:n}` (arrays always present);
  - ReloadError.Code → 409 via writeAPIErrorDetails, type `invalid_request_error`, message `config reload
    rejected` (or ReloadError.Message), code = Code, details.conflicts when present. Codes: reload_in_progress,
    demo_config, reload_unavailable, reload_invalid_config, reload_conflict, reload_driver_error. Hook errors
    arrive as reload_conflict with subject "reload" (T20 maps them so; there is NO ErrReloadApply).
  - reloadFn nil → 409 reload_unavailable.
- `internal/proxy/proxy.go`: config-derived maps (modelSelector, modelVRAM, modelAliases, modelUpstream,
  modelGPU, modelPinned, modelAPIKey, modelDefaultParams) move behind ONE `atomic.Pointer[configMaps]` struct;
  every reader loads once per request (canonicalModel, aliasesFor, handleModels, handleModelGet, the
  inference path). The reload hook rebuilds configMaps from the new resolved config and swaps the pointer —
  no in-place mutation ever. Register the hook + ModeState implementation with app at Build time (app.go
  wiring line in Build is allowed here).
- `internal/proxy/modes.go`: `reconcileModes(newCfg, plan)` under modeMu: update options/default/keep_warm/
  auto_wake/alias; preserve active option (Diff guarantees survival; `off` always survives); add new modes at
  default (no auto-wake on reload); delete removed modes; rebuild modelToMode/identifier maps; then
  saveModeStateFile with the FULL new map (existing temp+rename pattern; surviving selections kept, new
  defaults written, removed dropped — D26.6). **saveModeStateFile takes p.modeMu.RLock internally — do NOT
  call it while holding p.modeMu.Lock (deadlock).** Build the reconciled state snapshot under modeMu.Lock,
  release the lock, then call saveModeStateFile with that snapshot. Expose `ActiveOption(name)`/`Switching(name)` for the ModeState
  interface (RLock). The mid-switch re-check happens in App.Reload BEFORE ApplyReload (D27.3); if a mode
  nonetheless flipped to switching between that check and reconcile, **skip that mode's update and keep its
  old entry — no error** (the hook is infallible by construction; the mode picks up the new config on the next
  reload).
- `cmd/scheduler/main.go`: runServe calls `application.SetReloadSource(configPath, cfg.Demo)` after Build
  (the app variable is named `application`); a DEDICATED
  `signal.Notify(ch, syscall.SIGHUP)` goroutine (NOT NotifyContext — SIGHUP must not shut down, scout-verified)
  calls app.Reload with a background ctx and logs the summary or the conflicts via slog; never exits the daemon.
- node-agent: untouched (no reload source → endpoint 409 reload_unavailable if ever registered).

## Owns
- `internal/proxy/reload.go` (new)
- `internal/proxy/reload_test.go` (new)
- `internal/proxy/proxy.go`
- `internal/proxy/modes.go`
- `internal/proxy/modes_test.go`
- `internal/proxy/proxy_test.go`
- `cmd/scheduler/main.go`

## Touches
- `internal/app/app.go`: ONLY the Build-time wiring of `Options.ReloadFn` (mapping App.Reload typed errors to
  proxy.ReloadError codes), `SetModeState(p)` and `SetReloadHook(p.reconcileAndSwap)` registrations. T20 owns
  the rest of app.go.
- Keep PR #8 switching progress/ETA and T15 SSE paths intact; existing mode-gate/auth tests pass.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestReload|TestProxyAuth|TestProxyMode' -v`
- Tests: endpoint admin-scoped (401 without token when auth set); 200 summary shape; every 409 code mapped
  from its typed error; conflicts details shape; alias swap routes new requests while an in-flight SSE stream
  (T15 path) completes; held lease survives; mode reconcile preserves active option, adds at default, drops
  removed, rewrites state file (existing state-file test still passes); mid-switch → 409; concurrent reload →
  409 reload_in_progress; SIGHUP goroutine invokes Reload (function-level test with a fake Reloader).

## Orchestrator checks
- Orchestrator: live daemon — long mock stream + lease held, edit aliases, SIGHUP, stream completes, lease
  intact; rejected hard change names conflicts; curl POST reload with admin token.
## Out of scope
- Manager/app core (T20), Diff (T19), node-agent reload, UI reload button, `vramsched reload` verb.
