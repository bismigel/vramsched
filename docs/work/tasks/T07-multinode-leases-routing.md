---
id: T07
title: Multi-node leases, per-GPU heartbeats, central placement fidelity, and immediate state push
status: done
depends: T01 T04
delegation: worker
wave: 3
---
## Goal
Upgrade cluster heartbeats, node scoring, and `node-agent` so central placement accurately accounts for per-GPU capacity, active lease reservations, and real-time model state changes instead of waiting for stale 10s heartbeats.

## Decisions
Implements cluster/scorer/node-agent parts of **D1, D2, D7, D10** (`docs/plan/decisions.md`).

1. **Cluster heartbeat model (`internal/cluster/registry.go`):**
   - Extend `cluster.Node`:
     ```go
     GPUs               []telemetry.GPUDevice `json:"gpus,omitempty"`
     ReservedVRAMMB     int64                 `json:"reserved_vram_mb,omitempty"`
     GPULeaseReservedMB map[string]int64      `json:"gpu_lease_reserved_mb,omitempty"`
     ```
   - Deep-copy `GPUs` and `GPULeaseReservedMB` in `Heartbeat` and `copyNode` so callers cannot mutate registry state.
   - Add `Registry.FindLeaseNode`? No — lease routing table belongs in `internal/proxy` (`T08`); `cluster.Registry` stays focused on node heartbeats.

2. **Placement scorer (`internal/scheduler/scorer.go`):**
   - Extend `PlacementRequest`:
     - `GPU string` (optional per-GPU target spec, e.g. `"name:A4500"` or `"0"`).
     - `RequireModel bool` (when `true`, only score nodes that advertise `req.ModelID` in `node.Models`; when `false`, score any eligible node — used for lease placement!).
     - `OptimisticInFlight map[string]int` (optional map of `nodeID -> inFlightCount` tracked on central scheduler between heartbeats; penalized `-10` per in-flight request just like `node.Queued`).
   - Hard filters in `ScoreNodes`:
     - Fresh heartbeat (`now.Sub(node.LastHeartbeat) <= MaxHeartbeatAge`).
     - `matchesSelector(node, req.NodeSelector)`.
     - If `req.RequireModel`: `_, ok := node.Models[req.ModelID]` must be true.
     - Capacity check:
       - If `len(node.GPUs) > 0`:
         - Resolve matching GPUs via `telemetry.ResolveGPUs(node.GPUs, req.GPU)`. If error or none match, filter node out.
         - If `req.GPU == ""` or `"auto"`: at least one GPU on the node must have `gpu.VRAMTotalMB >= req.VRAMRequiredMB` (do NOT pass a 24 GB model onto a 20 GB + 6 GB node!).
         - Else (explicit GPU list like `"0,1"`): sum of resolved GPUs' `VRAMTotalMB >= req.VRAMRequiredMB`.
       - Else (no per-GPU list): fall back to `node.VRAMTotalMB >= req.VRAMRequiredMB`.
   - Soft scoring:
     - `+100` if `node.Models[req.ModelID] == "Active"`.
     - `+50` if `node.Models[req.ModelID] == "SleepingL1"`.
     - `+20` fits without eviction:
       - Subtract lease reservations!
       - If `len(node.GPUs) > 0`: check whether a resolved GPU (or sum for explicit multi-GPU) has `gpu.VRAMFreeMB - leaseReserved(node, gpu) >= req.VRAMRequiredMB + req.SafetyMarginMB`.
       - Else: `node.VRAMFreeMB - node.ReservedVRAMMB >= req.VRAMRequiredMB + req.SafetyMarginMB`.
     - `-10` per `queued` on node (`sum(node.Queued)`) AND `-10` per `req.OptimisticInFlight[node.NodeID]`.
   - Keep `ScoreNodes` returning all eligible nodes sorted descending by score (so `T08` can iterate candidates for dial-failure failover!).

3. **Node agent upgrades (`cmd/node-agent/main.go`):**
   - Populate `payload.GPUs = snap.GPUs`, `payload.ReservedVRAMMB = application.Leases.ReservedVRAMMB()`, and `payload.GPULeaseReservedMB = application.Leases.ReservedVRAMByGPU()` in `heartbeatLoop`.
   - **Immediate state-change heartbeat push:**
     - Create a buffered channel `trigger := make(chan struct{}, 1)`.
     - Register a state-change hook (via `application.Manager.SetOnStateChange` if available — note `T05` adds `SetOnStateChange` on `Manager`; to keep `T07` independent of `T05`, check via a local interface `type stateNotifier interface{ SetOnStateChange(func(string, driver.State, driver.State)) }` or wire it directly if `T05` is already merged; using the interface check guarantees `T07` compiles in parallel with `T05`!).
     - In `heartbeatLoop`, `select` on `<-ctx.Done()`, `<-ticker.C`, and `<-trigger` (with a small 100ms debounce so rapid bursts coalesce into one push).
   - **Cluster auth header (D10):**
     - If `cfg.Cluster.AuthTokenEnv != ""`, read `os.Getenv(cfg.Cluster.AuthTokenEnv)` and attach `Authorization: Bearer <token>` to outgoing heartbeat `POST /api/v1/nodes/heartbeat` requests.
   - **GPU label discovery on mixed-vendor hosts:**
     - If `snap.GPUVendor == "mixed"`, set `labels["gpu.vendor"] = "mixed"` AND populate `labels["gpu.nvidia"] = "true"`, `labels["gpu.amd"] = "true"`.

## Owns
- `internal/cluster/registry.go`
- `internal/cluster/registry_test.go`
- `internal/scheduler/scorer.go`
- `internal/scheduler/scorer_test.go`
- `cmd/node-agent/main.go`

## Touches
- None outside `Owns`.

## Acceptance
- proof: `go test -race -count=1 -v ./internal/cluster/... ./internal/scheduler/... ./cmd/node-agent/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests must cover:
  1. `Registry` preserves and deep-copies `GPUs`, `ReservedVRAMMB`, `GPULeaseReservedMB`.
  2. `ScoreNodes` rejects a multi-GPU node (20 GB + 6 GB) for a 24 GB single-GPU (`gpu: "auto"`) model, while accepting it for a 18 GB model.
  3. `ScoreNodes` subtracts `ReservedVRAMMB` / `GPULeaseReservedMB` when computing the `+20 fits_without_eviction` bonus.
  4. `ScoreNodes` applies `-10` penalty for `OptimisticInFlight` and filters by `RequireModel` vs lease placement (`RequireModel: false`).
  5. `ScoreNodes` with `GPU: "name:A4500"` matches only nodes containing an A4500 GPU.

## Out of scope
- Central proxy forwarding of `/v1/leases` and dial-failure failover (`T08`).
- Cluster auth validation on the central scheduler HTTP handler (`T08`).
