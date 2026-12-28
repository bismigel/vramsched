---
id: T13
title: Typed capacity errors naming GPU blockers
status: ready
depends: none
delegation: worker
wave: 1
---
## Goal
When admission fails fast, the error carries *who* holds the VRAM: leases (id + holder), non-evictable models,
and external (non-vramsched) usage — so T16 can put them in OpenAI `error.details` and clients can see the blocker.

## Decisions
- D21. Read `docs/plan/decisions.md` row D21.
- New exported types in `internal/scheduler`:
  ```go
  type Blocker struct { Kind string /* lease|model|external */; ID string; Owner string; VRAMMB int64; State string }
  type CapacityError struct {
      Kind string /* vram|ram */; GPUs []string; RequiredMB, FreeMB int64; Blockers []Blocker
  }
  func (e *CapacityError) Error() string  // same wording as today's ErrInsufficientVRAM/RAM messages
  func (e *CapacityError) Unwrap() error  // ErrInsufficientVRAM or ErrInsufficientRAM by Kind
  ```
  `errors.Is(err, ErrInsufficientVRAM)` must keep working everywhere (existing tests unchanged).
- Every fail-fast return of `ErrInsufficientVRAM`/`ErrInsufficientRAM` in `Evictor` — wrapped (`fmt.Errorf("%w: ...")`)
  AND bare sentinel returns (held-lease path, RAM paths) — becomes a `*CapacityError` (message text preserved or
  extended, never shortened). Target-resolution failures (`resolveTargets`, e.g. a bad GPU spec) stay wrapped
  sentinels — they are config errors, not capacity shortages (no blockers).
- Blocker population (best-effort, must not block or error):
  - **lease**: new additive callback `SetLeaseBlockersByGPU(fn func(gpu string) []Blocker)` on Evictor (stored
    under the same leaseMu as SetLeaseReserveByGPU; implements D21's lease-blocker requirement without breaking
    the existing reservation callback signature); wired in `app.Build` next to the existing lease wiring from
    `lease.Manager.ActiveByGPU(gpuLabel)` (new helper reusing the SAME label resolution as
    `ReservedVRAMMBForGPU`: empty/"all"/"__all__" lease.GPU is host-wide and counts as a blocker on EVERY target
    GPU; splitGPULabel/gpuLabelsOverlap semantics). `ID`=lease id, `Owner`=lease.Holder, `VRAMMB`=lease.VRAMMB,
    `State`="held".
  - **model**: from `e.manager.Snapshots()` on the target GPU(s): pinned, in-flight, Starting/Stopping, or
    `min_active_duration`-protected models that blocked eviction. `ID`=model id, `State`=FSM state,
    `VRAMMB`=snapshot.VRAMRequiredMB, `Owner`="" (models have no owner).
  - **external**: residual = telemetry used − Σ model VRAM on GPU − Σ lease VRAM on GPU, when > 0.
    `ID`="external", `Owner`="", `State`="".
  - Multi-GPU targets ("0,1"): `GPUs` lists every target label; blockers collected across the union, deduped by
    Kind+ID (a host-wide lease appears once).
  - RAM failures: Kind "ram", RequiredMB/FreeMB from the RAM check, blockers may be empty.
- Sort blockers by VRAMMB desc; the largest is the "top blocker" T16 will name in the message.
- `lease.Manager`: add `ActiveByGPU(gpuLabel string) []Lease` using the same resolution logic as
  `ReservedVRAMMBForGPU` (extract the shared helper if needed). No existing signature changes.

## Owns
- `internal/scheduler/evictor.go`
- `internal/scheduler/evictor_test.go`
- `internal/lease/manager.go`
- `internal/lease/manager_test.go`
- `internal/app/app.go`

## Touches
- `internal/app/app.go`: ONLY the lease-blockers callback wiring next to the existing `SetLeaseReserveByGPU` call.
  No other app.go change (T15/T20 own other regions later).

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/scheduler ./internal/lease -run 'TestEvictor|TestLease' -v`
- New tests: fail-fast with a held lease → `errors.As` CapacityError with Blockers containing {Kind:"lease", ID,
  Owner, State:"held"}; host-wide lease blocks every GPU; pinned-model blocker; external residual blocker;
  multi-GPU dedup; `errors.Is` compatibility; blockers sorted desc; RAM kind; bare-sentinel fail-fast paths also
  yield CapacityError; resolveTargets config error stays a plain wrapped sentinel.

## Orchestrator checks
- Orchestrator: review that no admission slow-path behavior changed (only error payloads).
## Out of scope
- HTTP error payloads (T16), evictor admission logic changes (none allowed).
