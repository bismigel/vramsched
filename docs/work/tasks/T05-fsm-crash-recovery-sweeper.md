---
id: T05
title: FSM crash recovery, RAM-aware idle sweeper, two-stage L2 TTL, orphan-wake abort, and queue cap
status: done
depends: T02 T03 T04
delegation: split
wave: 3
---
## Goal
Wire the new per-GPU/priority admission and resting-target callbacks into `internal/manager`, add immediate FSM recovery when a subprocess crashes, make `SweepIdle` respect `/proc/meminfo` `MemAvailable` and separate `sleep_l2_ttl`, abort orphan wakes when all waiters cancel, enforce `max_queue_depth` (`ErrQueueFull`), and expose explicit `Wake` / `ModelGPU` methods for admin controls and eviction scoping.

## Decisions
Implements FSM & sweeper parts of **D2, D3, D5, D6, D9, D11** (`docs/plan/decisions.md`).

1. **New sentinel error & interfaces (`internal/manager/fsm.go`):**
   - Export `ErrQueueFull = errors.New("model queue is full")`.
   - Add optional `PriorityAdmitter` interface (keeping legacy `Admitter` working):
     ```go
     type AdmitParams struct {
         ModelID     string
         GPU         string
         VRAMMB      int64
         HostRAMMB   int64
         Priority    Priority
         Warm        bool
         ShouldAbort func() bool
     }
     type PriorityAdmitter interface {
         AdmitWithParams(ctx context.Context, params AdmitParams) (resolvedGPU string, err error)
     }
     ```
     (Or directly implement a thin adapter in `app.go` / `Evictor` — `Evictor` can implement `AdmitWithParams` in `T09` or we can define `AdmitParams` cleanly here and have `Manager.admit` check `PriorityAdmitter` first and fall back to `Admitter.AdmitModel`).
   - Add `RestingTargetSelector` callback on `Manager`:
     ```go
     type RestingTargetSelector func(ctx context.Context, snap ModelSnapshot) (driver.State, bool)
     func (m *Manager) SetRestingTargetSelector(fn RestingTargetSelector)
     ```
   - Add `StateChangeHook` callback on `Manager` (used by `node-agent` in `T07`/`T09` to push immediate heartbeats on state transitions):
     ```go
     func (m *Manager) SetOnStateChange(fn func(modelID string, from, to driver.State))
     ```
     Always invoke the hook outside `m.mu` (via goroutine or after unlock) so callbacks never deadlock.

2. **Model config options & snapshot extensions (`internal/manager/fsm.go`):**
   - Extend `ModelOptions`:
     - `GPU string` (configured GPU target, e.g. `"0"`, `"1"`, `"auto"`, `""`)
     - `SleepL2TTL time.Duration` (defaults to `IdleTTL` if `<= 0`)
     - `MaxQueueDepth int` (0 = unlimited)
     - `CancelOrphanWakes *bool` (defaults to `true`)
   - Extend `ModelSnapshot`:
     - `GPU string `json:"gpu,omitempty"`` (resolved GPU if assigned during wake, else configured `GPU`)
   - Add `Manager.ModelGPU(modelID string) string`: returns current resolved/configured GPU for `Evictor.SetModelGPUResolver`.

3. **Process crash recovery (`internal/manager/fsm.go`):**
   - Add `Manager.HandleUnexpectedExit(modelID string, cause error)`:
     - Locks `model.mu`.
     - If `model.state == driver.StateActive` and `model.transition == nil`:
       - Transitions `model.state` to `driver.StateUnloaded` (extend `allowedTransitions[StateActive][StateUnloaded] = true` for crash recovery, or allow forced crash reset with explicit `transitionCrashLocked`), clears `model.endpoint = ""`, updates `stateSince`, logs warning `"model process exited unexpectedly"`, invokes `onStateChange`, and calls `dispatchLocked()` so any waiting requests trigger a fresh wake!
   - Also expose `Manager.Wake(ctx context.Context, modelID string, pri Priority) error` for manual pre-warming (`POST /api/v1/models/{id}/wake` in `T08`): acquires and immediately releases `inFlight` (or wakes without needing a request body), returning any wake error.

4. **Orphan-wake cancellation (`internal/manager/fsm.go`):**
   - In `Model.runWake`:
     - Determine highest waiter priority across `m.waiters.items` (`maxPriorityLocked()`).
     - Provide `shouldAbort := func() bool`: if `m.cancelOrphanWakes`, locks `m.mu`, purges canceled waiters, and returns `m.waiters.len() == 0`.
     - Pass `shouldAbort` into `PriorityAdmitter`.
     - Immediately after admission returns and BEFORE calling `m.driver.Acquire(ctx)`: if `shouldAbort()` is true, clear `m.transition = nil`, roll back state to `op.from`, and return without booting the engine!
     - If `m.transition` is set to `StateStarting` BEFORE `admit`? **No — keep `StateStarting` transition AFTER admission grants the slot (or mark `Transition == "wake"` during admission and set `StateStarting` once admitted so `Evictor.StartingVRAM` counts it as soon as it owns the GPU slot!).** Specifically:
       - Once `admit` returns `(resolvedGPU, nil)`, store `m.resolvedGPU = resolvedGPU`, transition to `StateStarting` (so `StartingVRAM` sees it immediately while `driver.Acquire` loads weights!), release `m.mu`, and call `m.driver.Acquire(ctx)`.
       - Note: `admit` itself holds the GPU queue slot until `StateStarting` is visible? Even better: have `PriorityAdmitter` return a `releaseSlot func()` (or `Manager` sets `StateStarting` before releasing the GPU admission lock) — **YES!** Think about that race: if `admit` releases the GPU lock and THEN `runWake` acquires `m.mu` to set `StateStarting`, another goroutine could slip into `admit` in that microsecond gap!
       - **Exact rule to close that gap:** Pass `onAdmitted func(resolvedGPU string) error` callback into `AdmitParams` (invoked while `Evictor` still holds the GPU admission lock) that sets `m.resolvedGPU = resolvedGPU` and transitions `m.state = StateStarting` under `m.mu` BEFORE `Evictor` releases the GPU admission lock!

5. **Max queue depth (`internal/manager/fsm.go`, `internal/manager/queue.go`):**
   - In `Model.acquire`: after locking `m.mu`, purge canceled waiters. If `m.state != driver.StateActive` (or `m.transition != nil`) and `m.maxQueueDepth > 0` and `m.waiters.len() >= m.maxQueueDepth`:
     - If incoming `pri == PriorityInteractive`, allow bypassing queue cap (or evict lowest-priority non-interactive queued waiter with `ErrQueueFull`? Simpler & cleaner: check `m.waiters.len() >= m.maxQueueDepth && pri != PriorityInteractive` -> return `ErrQueueFull`).

6. **RAM-aware idle sweeper & two-stage L2 TTL (`internal/manager/fsm.go`, `internal/scheduler/sweeper.go`):**
   - In `Manager.SweepIdle(ctx, now)`:
     - For `StateActive` when `now.Sub(snap.LastUsed) >= model.idleTTL`:
       - If `m.restingSelector != nil`, call `target, ok := m.restingSelector(ctx, snap)`.
       - Fallback (no selector wired): prefer `SleepingL1`, else `Unloaded`.
     - For `StateSleepingL1` when `now.Sub(snap.StateSince) >= model.sleepL2TTL`:
       - Prefer `SleepingL2`, else `Unloaded`.
     - Emit `m.metrics.IncEviction(snap.ID, string(target))` (or `"idle_" + string(target)`? Keep label `target` consistent with `string(target)` so Prometheus label cardinality stays bounded!).
   - In `internal/scheduler/sweeper.go`: keep `Sweeper.Run`, and pass a per-sweep timeout context (e.g. `min(30s, interval)` or `ctx`) so one stuck driver doesn't hang the sweeper forever.

## Owns
- `internal/manager/fsm.go`
- `internal/manager/fsm_test.go`
- `internal/manager/queue.go`
- `internal/scheduler/sweeper.go`

## Touches
- `internal/scheduler/evictor.go`: implement `manager.PriorityAdmitter` (`AdmitWithParams`) calling `params.OnAdmitted(resolvedGPU)` while holding the GPU admission lock (small adapter method delegating to `Admit`).

## Acceptance
- proof: `go test -race -count=1 -v ./internal/manager/... ./internal/scheduler/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests in `internal/manager/fsm_test.go` must cover:
  1. `HandleUnexpectedExit` resets `StateActive` -> `StateUnloaded`, clears endpoint, invokes `OnStateChange`, and next `Acquire` wakes cleanly.
  2. `SweepIdle` with `RestingTargetSelector` returning `SleepingL2` (simulating low `MemAvailable`) transitions `Active -> SleepingL2` instead of `SleepingL1`.
  3. Two-stage TTL: `IdleTTL: 50ms`, `SleepL2TTL: 200ms` transitions `Active -> SleepingL1` at 60ms, stays `SleepingL1` at 100ms, transitions `SleepingL1 -> SleepingL2` at 220ms.
  4. Orphan-wake abort: single waiter cancels while wake is waiting in admission -> `driver.Acquire` is NOT called and model returns to resting state.
  5. `MaxQueueDepth: 2`: 3rd non-interactive waiter while `Starting` immediately fails with `ErrQueueFull`; an `interactive` waiter is still admitted.
  6. `Manager.Wake` warms an unloaded model and leaves `InFlight == 0`.

## Out of scope
- Wiring `OnExit`, `SetRestingTargetSelector`, `SetOnStateChange` in `internal/app/app.go` (`T09`).
- HTTP `429 Retry-After` mapping for `ErrQueueFull` (`T08`).
