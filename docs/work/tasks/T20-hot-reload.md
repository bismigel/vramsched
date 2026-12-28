---
id: T20
title: Hot reload core — manager ApplyReload + app orchestration
status: ready
depends: T19 T18
delegation: split
wave: 5
---
## Goal
The runtime half of hot reload: `App.Reload` reads the startup config, diffs it (T19), pre-builds drivers,
and applies an atomic plan to the manager and proxy without killing in-flight streams or leases. This task is
the manager + app core; T23 adds the HTTP endpoint, proxy map swap, mode reconciliation and SIGHUP.

## Decisions
- D19 + D26 + **D27** (the full concurrency contract — every scout gap settled there). Read all three rows.
- **Split task**: orchestrator reviews the lock design line by line and proves in-flight/lease survival.

### internal/manager/fsm.go
- **Race-free reads (D27.5)**: `Model.driver` moves behind `type driverBox struct { d driver.EngineDriver }`
  stored in `m.driverPtr atomic.Pointer[driverBox]`; add `m.currentDriver() driver.EngineDriver` and switch
  EVERY reader to it (snapshot, SupportsState, SweepIdle paths, evict, runWake, Close, Acquire, endpoint reads).
  `startupTimeout` becomes `atomic.Int64` nanos (all readers updated). `idleTTL`/`sleepL2TTL` become
  `atomic.Int64` nanos (D26.4; SweepIdle reads them lock-free today). `nodeSelector` is cloned UNDER model.mu
  in snapshot (mutated only on hard swap under model.mu). Existing TTL/transition tests pass unchanged.
- **Warmup (D27.16)**: `runWake` snapshots `m.warmup` ONCE under model.mu into a local before use (fixes the
  current double read); the warmup call and benchmark append use that local. Soft swap stores under model.mu.
- **Removed flag (D27.6)**: `m.removed atomic.Bool`; set under model.mu before detach; `acquire`/EnsureActive
  entry checks it under model.mu → `ErrModelNotFound` (a goroutine holding a detached *Model can't start work).
- `Manager.ApplyReload(plan *config.Plan, built map[string]driver.EngineDriver, opts map[string]manager.ModelOptions) error`
  (D27.1 — runtime options come from app; manager never reads config/env):
  - Validate FIRST (no mutation): every plan.Added ID and hard-updated ID present in `built`; no extra IDs;
    opts covers added/hard/soft-updated IDs; missing/extra → error naming the ID (D27.9).
  - Hold manager.mu for the structural mutation. Per model, under model.mu, **re-check** (D27.8): for hard
    changes/removals require state==Unloaded && inFlight==0 && queued==0 && transition==nil && !removed &&
    still in map; for adds require name absent. Any failure → `ErrReloadConflict{config.Conflict{Subject, Field:
    "state", Reason, State}}` (App wraps into ErrReloadConflicts → 409 reload_conflict, D27.4).
  - Adds: register via `newModel` with opts[id] (same probing as Build — pinned/adopted may seed Active,
    D27.7). Removals: set removed, detach from map/order. Hard swaps: store new driverBox + option atomics.
    Soft: store TTL atomics + warmup swap from opts[id].
  - **Close OUTSIDE manager.mu** (D27.10): collect old/removed drivers during the locked phase, then Close
    each with context.Background() + 2s timeout (mirror cleanupDrivers); failure → slog warning, never error.
  - No FSM transition-table changes. Leases/registry/telemetry/sweepers untouched.

### internal/app/app.go
- Extract `buildDriverFor(mc config.ModelConfig, onExit func(error)) (driver.EngineDriver, error)` (D27.2):
  Build keeps its existing nil-guarded mgr closure as onExit (behavior identical); Reload binds the live mgr.
- Extract `modelOptionsFor(mc, cfg, resolvedAPIKey) manager.ModelOptions` from Build's loop (MaxQueueDepth,
  CancelOrphanWakes, TTLs, StartupTimeout, GPU, WarmupFunc via buildWarmupFunc). Reload builds opts for
  added/hard/soft-updated models; soft warmup/api-key changes get a rebuilt WarmupFunc too (D27.15).
- `App.SetReloadSource(path string, demo bool)` (D26.3/D27.13): empty path → Reload returns ErrReloadUnavailable;
  re-call overwrites. `App.SetModeState(ms ModeState)` with
  `ModeState interface { ActiveOption(mode string) string; Switching(mode string) bool }` (D27.12); nil → ""/false.
- `App.SetReloadHook(fn func(newCfg *config.Config, plan *config.Plan) error)` — T23 registers the infallible
  map-swap + mode-reconcile hook.
- Config storage (D27.11): add `cfgPtr atomic.Pointer[config.Config]` + `CurrentConfig()`; write a.Config under
  reloadMu and store cfgPtr on success.
- `App.Reload(ctx) (*ReloadResult, error)` sequence:
  1. `reloadMu.TryLock` else `ErrReloadInProgress` (D26.2); defer unlock.
  2. source unset/empty → `ErrReloadUnavailable`; demo → `ErrDemoConfig`.
  3. `config.Load(path)` failure → `ErrReloadInvalidConfig{Msg}`.
  4. `config.Diff(CurrentConfig(), new, liveFromManager, activeOptionFn, switchingFn)`; conflicts →
     `ErrReloadConflicts{Conflicts}`.
  5. **Mid-switch re-check** (D27.3): if any mode's switching() is now true → ErrReloadConflicts with that
     conflict (before any mutation).
  6. Pre-build drivers for added+hard via buildDriverFor (failure → close all built, `ErrReloadDriver{Model,Msg}`);
     build opts via modelOptionsFor.
  7. `manager.ApplyReload(plan, built, opts)`; ErrReloadConflict → wrap into ErrReloadConflicts.
  8. Invoke hook (infallible by construction); error → `ErrReloadApply{Msg}` (manager stays applied, old cfg
     kept — D27.3).
  9. Store new cfg (reloadMu + cfgPtr); return `ReloadResult{Added, Removed, Updated []string, Unchanged int}`
     with NON-NIL empty slices, config order (D27.14).
- Exported typed errors → T23 409 codes: ErrReloadInProgress→reload_in_progress, ErrDemoConfig→demo_config,
  ErrReloadUnavailable→reload_unavailable, ErrReloadInvalidConfig→reload_invalid_config,
  ErrReloadConflicts→reload_conflict, ErrReloadDriver→reload_driver_error, ErrReloadApply→reload_apply_error.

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
- Tests: ApplyReload add/remove/hard/soft with a fake plan + opts; built-map missing/extra rejected before
  mutation; structural re-check rejects a model that became Active/transitioning since Diff; removed-flag
  rejects acquire on a detached model; atomic TTL/driver/timeout race tests (concurrent SweepIdle + snapshot +
  soft/hard reload, -race); warmup single-snapshot swap race test; driver Close-failure tolerated (outside
  manager.mu); pre-build failure closes built drivers and mutates nothing; TryLock concurrency →
  ErrReloadInProgress; demo/unset-source/empty-path/invalid-file typed errors; mid-switch re-check →
  ErrReloadConflicts; hook error → ErrReloadApply with old cfg kept; ReloadResult non-nil empty slices;
  **in-flight Acquire completes across ApplyReload; held lease untouched** (lease manager not referenced).

## Orchestrator checks
- Orchestrator: review lock scope (manager.mu vs model.mu vs atomics) line by line; live SIGHUP check at T23.
## Out of scope
- HTTP endpoint, proxy atomic map swap, mode reconcile, SIGHUP wiring, CLI (all T23). Diff library (T19).
