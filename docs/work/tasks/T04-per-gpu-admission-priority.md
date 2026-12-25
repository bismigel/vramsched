---
id: T04
title: Per-GPU serialized admission, cross-model priority queue, pending VRAM, and fail-fast eviction
status: done
depends: T01 T02
delegation: split
wave: 2
---
## Goal
Eliminate concurrent-wake CUDA OOM races, cross-GPU interference, eviction livelocks, double-evictions, and priority inversions by introducing a serialized per-GPU admission controller with a cross-model/lease priority queue (`interactive > warm > api > batch > FIFO`), pending `Starting` VRAM accounting, fail-fast on impossible capacity, bounded post-eviction VRAM release polling, and per-GPU lease reservations.

## Decisions
Implements **D2, D3, D4, D5 (resting target helper)** (`docs/plan/decisions.md`).

1. **Sentinel errors (`internal/scheduler/evictor.go`):**
   - Export `ErrInsufficientVRAM = errors.New("scheduler: insufficient VRAM on target GPU")`.
   - Export `ErrInsufficientRAM = errors.New("scheduler: insufficient host RAM")`.

2. **GPU admission queue (`internal/scheduler/gpu_queue.go`, new):**
   - Implement a per-key (GPU key, e.g. `"gpu:0"`, `"gpu:0,1"`, or `"all"`) serialized admission queue:
     - Callers enqueue with `(priority manager.Priority, warm bool, seq uint64, ctx context.Context)` and wait for turn ownership.
     - Ordering matches D3: `interactive` first, then `warm`, then higher `Priority`, then FIFO `seq`.
     - If a waiter's `ctx.Done()` fires while queued, it removes itself immediately and returns `ctx.Err()` without blocking others.
     - For multi-GPU requests (e.g. `gpu: "0,1"`), acquire GPU keys in sorted ascending order (or use a global multi-GPU barrier when any request spans >1 GPU) to guarantee deadlock freedom.

3. **Evictor upgrades (`internal/scheduler/evictor.go`):**
   - Extend `EvictorOptions`:
     - `EvictionReleaseTimeout time.Duration` (default `15 * time.Second`).
     - `MinActiveDuration time.Duration` (default `0`).
   - Add `AdmissionRequest` struct:
     ```go
     type AdmissionRequest struct {
         ModelID     string
         GPU         string           // "", "auto", "0", "0,1", "GPU-...", "name:..."
         VRAMMB      int64
         HostRAMMB   int64
         Priority    manager.Priority
         Warm        bool
         ShouldAbort func() bool      // optional: true when all waiters canceled
     }
     ```
   - Add methods (keeping existing `AdmitModel` and `EnsureFree` delegating to the new methods for backwards compatibility until `T05` wires them):
     - `Admit(ctx context.Context, req AdmissionRequest) (resolvedGPU string, err error)`
     - `EnsureFreeForGPU(ctx context.Context, gpu string, vramMB, hostRAMMB int64, pri manager.Priority, excludeModel string, shouldAbort func() bool) (resolvedGPU string, err error)`
     - `ChooseRestingTarget(ctx context.Context, ms manager.ModelSnapshot) (driver.State, bool)` (used by `Manager.SweepIdle` in `T05` to check `MemAvailable` before choosing `SleepingL1` vs `SleepingL2`).
   - **Per-GPU resolution:**
     - Collect telemetry via `CollectFresh` if collector implements `telemetry.FreshCollector` (else `Collect`).
     - If `len(snap.GPUs) > 0`:
       - Resolve `req.GPU` via `telemetry.ResolveGPUs(snap.GPUs, req.GPU)`.
       - If `req.GPU == ""` or `"auto"` and `len(snap.GPUs) > 1`:
         - Score candidate single GPUs: prefer a GPU where `free - reserved - pending >= need`; otherwise pick the single GPU with `VRAMTotalMB >= need` that has the most reclaimable VRAM (or largest `VRAMTotalMB`). Return `ErrInsufficientVRAM` if no single GPU has `VRAMTotalMB >= need`.
       - If explicit multi-GPU (e.g. `"0,1"`): check aggregate across only those resolved GPUs; fail fast if sum of their `VRAMTotalMB < need`.
     - If `len(snap.GPUs) == 0` (mock/single aggregate collector): fall back to `snap.VRAMTotalMB` / `snap.VRAMFreeMB` on key `"all"`.
   - **Pending `Starting` VRAM accounting:**
     - Add `StartingVRAM(gpuKey string, excludeModel string) int64`: sums `VRAMRequiredMB` for all models in `e.manager.Snapshots()` whose `State == StateStarting` (or `Transition == "wake"`), `ID != excludeModel`, and whose assigned GPU overlaps `gpuKey`.
     - Effective available VRAM: `available = targetFreeMB - leaseReservedMB(gpuKey) - startingVRAMMB`.
   - **Host RAM check (`hostRAMMB > 0`):**
     - If `req.HostRAMMB > 0` and `snap.MemTotalMB > 0` and `snap.MemAvailableMB < req.HostRAMMB + e.ramBufferMB`, return `ErrInsufficientRAM` (fail fast if no SleepingL1 models can be demoted to L2/Unloaded; if SleepingL1 models exist on the host, demote LRU SleepingL1 -> SleepingL2/Unloaded to free host RAM first!).
   - **Fail-fast vs wait:**
     - If `need > targetTotalMB`: return `ErrInsufficientVRAM` immediately.
     - If `available < need` and `pickVictim` returns `nil`:
       - Check if any model on the target GPU is currently `InFlight > 0`, `Starting`, or `Stopping` (`Transition != ""`).
       - If **none** are transient (e.g. VRAM is held permanently by external process like Basalt, pinned models, or active leases with nothing evictable): return `ErrInsufficientVRAM` immediately instead of spinning until `startup_timeout`!
       - If transient models exist: sleep `pollInterval` and re-check (checking `shouldAbort()` before each retry).
   - **Anti-thrashing (`min_active_duration`):**
     - In `pickVictim`: if `e.minActiveDuration > 0` and `pri != manager.PriorityInteractive`, skip Active models where `time.Since(ms.StateSince) < e.minActiveDuration` (unless no other candidate exists and caller waits; mark as transient so it waits out the cooldown instead of failing fast).
   - **Bounded post-eviction release wait (prevent double-eviction):**
     - Record `beforeFree := targetFreeMB` before calling `e.manager.Evict(spanCtx, victim.ID, target)`.
     - After `Evict` returns nil, poll `CollectFresh` every `pollInterval` up to `e.evictionReleaseTimeout` until either `available >= need` OR `targetFreeMB >= beforeFree + min(victim.VRAMRequiredMB/2, need-beforeFree)` (VRAM noticeably increased), before looping to pick another victim.
   - **Scope victims to target GPU:**
     - `pickVictim` only considers models whose `GPU` overlaps the target GPU(s) (treat empty model `GPU` as overlapping when single-GPU/aggregate, or match resolved GPU index). Note: `manager.ModelSnapshot` will get `GPU string` in `T05`; until then, support reading `ms.NodeSelector["gpu"]` OR a `ModelGPU(id string) string` resolver hook on `Evictor` (`SetModelGPUResolver(fn func(string) string)`), so `T04` compiles independently of `T05`!

4. **Per-GPU lease manager (`internal/lease/manager.go`):**
   - Add `GPU string `json:"gpu,omitempty"`` to `lease.Request` and `lease.Lease`.
   - Extend `Capacity` interface (or check optional `GPUCapacity` interface):
     ```go
     type GPUCapacity interface {
         EnsureFreeForGPU(ctx context.Context, gpu string, vramMB, hostRAMMB int64, pri string, excludeModel string) (string, error)
     }
     ```
     (Or import `manager.Priority` / use a clean adapter in `app.go` so `internal/lease` stays decoupled from `internal/manager` — keep `internal/lease` dependency-free of `internal/manager` by passing `priority string`!)
   - Add `ReservedVRAMMBForGPU(gpu string) int64`: sums `VRAMMB` of active leases whose `GPU == ""` (host-wide) or matches `gpu`.
   - Add `ReservedVRAMByGPU() map[string]int64` (used by `T07` heartbeats).
   - `Evictor.SetLeaseReserveByGPU(fn func(gpu string) int64)` (keeping `SetLeaseReserve(fn func() int64)` as fallback).

## Owns
- `internal/scheduler/evictor.go`
- `internal/scheduler/evictor_test.go`
- `internal/scheduler/gpu_queue.go` (new)
- `internal/lease/manager.go`
- `internal/lease/manager_test.go`

## Touches
- None outside Owns (keep the existing Admitter interface backwards-compatible; T05 updates manager FSM wiring).

## Acceptance
- proof: `go test -race -count=1 -v ./internal/scheduler/... ./internal/lease/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests must cover:
  1. **Multi-GPU scoping (A4500 20 GB + 1660S 6 GB mock):** Model on GPU 1 (`vram_mb: 4500`) evicts another model on GPU 1 even though GPU 0 has 19 GB free, and NEVER evicts a model on GPU 0.
  2. **Concurrent admission serialization + pending `Starting` VRAM:** Two concurrent `Admit` calls each requesting 14 GB on a 20 GB GPU do not both pass when the first is `Starting` (even though mock `nvidia-smi` still shows 20 GB free).
  3. **Cross-model priority queue:** While a slot is busy, a `batch` request queues first, then an `interactive` request arrives; when released, `interactive` is admitted before `batch`.
  4. **Fail-fast on impossible capacity:** Requesting 24 GB on a 20 GB GPU, or requesting 10 GB when external process holds 16 GB with zero evictable models, returns `ErrInsufficientVRAM` immediately (< 100ms), NOT after timeout.
  5. **Bounded post-eviction release wait:** Victim 1 takes 3 polls to release VRAM after `Evict()` returns; Evictor waits for Victim 1's VRAM to drop and does NOT evict Victim 2.
  6. **Anti-thrash cooldown:** With `MinActiveDuration: 500ms`, a `batch` request waits instead of immediately evicting a freshly woken model, while an `interactive` request can evict it.
  7. **Per-GPU lease reservation:** Lease on `gpu: "0"` reserves VRAM only on GPU 0 and does not block admission on GPU 1.

## Out of scope
- Updating `Model.runWake` / `Manager.SweepIdle` to call the new `Evictor` methods (`T05`).
- Multi-node lease forwarding (`T07` & `T08`).
