---
id: T20
title: Hot reload core — manager ApplyReload + app orchestration
status: draft
depends: T19 T18
delegation: split
wave: 5
---
## Goal
The runtime half of hot reload: `App.Reload` reads the startup config, diffs it (T19), pre-builds drivers,
and applies an atomic plan to the manager and proxy without killing in-flight streams or leases. This task is
the manager + app core; T23 adds the HTTP endpoint, proxy map swap, mode reconciliation and SIGHUP.

## Decisions
- D19 + **D26** (the full implementation contract — every scout ambiguity settled there). Read both rows.
- **Split task**: orchestrator reviews the lock design below before implementation and proves the
  in-flight/lease survival checks personally.
- `internal/manager/fsm.go`:
  - `Model.idleTTL`/`sleepL2TTL` become `atomic.Int64` (nanos). ALL readers updated (SweepIdle reads them
    without model.mu today — D26.4); setters store atomically. Existing TTL tests pass unchanged.
  - `warmup` swaps under model.mu; `runWake` snapshots it under the same lock (local copy) before use.
  - `Manager.ApplyReload(plan *config.Plan, built map[string]driver.EngineDriver) error` — holds manager.mu
    for the whole structural mutation: add models (FSM Unloaded, options from plan.New), remove models
    (detach + close driver), hard-changed models (guaranteed Unloaded by Diff): install new driver/options
    FIRST, then Close old; Close failure → slog warning, never an error (D26.7). Soft fields: atomic TTL
    stores + warmup swap. No FSM transition-table changes. In-flight/queued models are never touched
    structurally (Diff guarantees; ApplyReload re-checks under the lock and returns an error naming the
    model if state changed since Diff — caller turns it into 409).
- `internal/app/app.go`:
  - Extract `buildDriverFor(mc config.ModelConfig, mgr *manager.Manager) (driver.EngineDriver, error)` from
    Build's existing closure pattern so new process drivers' OnExit reports to the LIVE manager (D26.8).
    Build uses it too (behavior identical).
  - `App.SetReloadSource(path string, demo bool)` (D26.3): stored fields; called by runServe (T23 wires the
    call; here just the method + fields). Unset → Reload returns a typed `ErrReloadUnavailable`.
  - `App.Reload(ctx) (*ReloadResult, error)`: `reloadMu.TryLock` else typed `ErrReloadInProgress` (D26.2);
    demo → typed `ErrDemoConfig`; read+`config.Load(path)` failure → typed `ErrReloadInvalidConfig{Msg}`;
    `config.Diff(old, new, liveFromManager, activeOptionFn, switchingFn)` — the mode accessors are injected
    via a small interface/setter the proxy satisfies (T23 implements it; here define
    `ModeState interface { ActiveOption(mode string) string; Switching(mode string) bool }` + setter);
    conflicts → typed `ErrReloadConflicts{Conflicts []config.Conflict}`; pre-build drivers for added +
    hard-changed models via buildDriverFor (failure → close all built, typed `ErrReloadDriver{Model, Msg}`);
    `manager.ApplyReload`; then invoke the registered proxy-apply hook
    `App.SetReloadHook(fn func(newCfg *config.Config, plan *config.Plan) error)` (T23 registers the map
    swap + mode reconcile); hook error → typed error (manager already applied — hook MUST be infallible by
    construction: it only swaps pointers/maps; document this); store new cfg atomically; return
    `ReloadResult{Added, Removed, Updated []string; Unchanged int}`.
  - Typed errors are exported so T23 maps them to the exact 409 codes (D26/D19): reload_in_progress,
    demo_config, reload_unavailable, reload_invalid_config, reload_conflict, reload_driver_error.
- Leases, registry, telemetry, sweepers: UNTOUCHED.

## Owns
- `internal/manager/fsm.go`
- `internal/manager/fsm_test.go`
- `internal/app/app.go`
- `internal/app/reload_test.go` (new)

## Touches
- `internal/app/app.go`: Build refactor to buildDriverFor must be behavior-identical (existing wiring tests/
  race suite prove it). No proxy/cmd/config edits here.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/manager -run 'TestApplyReload|TestSweepIdle|TestManager' -v && go test -race ./internal/app -v`
- Tests: ApplyReload add/remove/hard/soft with a fake plan; structural re-check rejects a model that became
  Active since Diff; atomic TTL race test (concurrent SweepIdle + soft TTL reload, -race); warmup swap race
  test; driver Close-failure tolerated; pre-build failure closes built drivers and mutates nothing;
  TryLock concurrency → ErrReloadInProgress; demo/unset-source/invalid-file typed errors; **in-flight Acquire
  completes across ApplyReload; held lease untouched** (lease manager not referenced).

## Orchestrator checks
- Orchestrator: review lock scope (manager.mu vs model.mu vs atomics) line by line; live SIGHUP check at T23.
## Out of scope
- HTTP endpoint, proxy atomic map swap, mode reconcile, SIGHUP wiring, CLI (all T23). Diff library (T19).
