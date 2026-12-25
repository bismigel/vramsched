---
id: T01
title: Per-GPU telemetry, mixed-vendor collection, AMD unit parsing, and TTL cache
status: done
depends: none
delegation: worker
wave: 1
---
## Goal
Expose per-GPU VRAM inventory (`[]GPUDevice`) alongside backwards-compatible aggregate totals in `internal/telemetry`, fix `amd-smi` unit scaling, collect both NVIDIA and AMD cards on mixed-vendor hosts in `auto` mode, and add short TTL + singleflight caching with a `CollectFresh` bypass so high-frequency eviction polls and `/status` scrapes do not spawn redundant `nvidia-smi` processes.

## Decisions
Implements **D1** and GPU matching helpers for **D2** (`docs/plan/decisions.md`).

1. **Data model in `internal/telemetry/telemetry.go`:**
   - Add struct:
     ```go
     type GPUDevice struct {
         Index       int    `json:"index"`
         UUID        string `json:"uuid,omitempty"`
         Name        string `json:"name,omitempty"`
         Vendor      string `json:"vendor"`
         VRAMTotalMB int64  `json:"vram_total_mb"`
         VRAMUsedMB  int64  `json:"vram_used_mb"`
         VRAMFreeMB  int64  `json:"vram_free_mb"`
     }
     ```
   - Add `GPUs []GPUDevice `json:"gpus,omitempty"`` to `Snapshot`.
   - Keep `VRAMTotalMB`, `VRAMUsedMB`, `VRAMFreeMB` populated as the sum across `GPUs` for backwards compatibility.
   - Add optional interface:
     ```go
     type FreshCollector interface {
         Collector
         CollectFresh(ctx context.Context) (Snapshot, error)
     }
     ```
   - Add helper `ResolveGPUs(gpus []GPUDevice, spec string) ([]GPUDevice, error)`:
     - `spec == ""` or `strings.EqualFold(spec, "auto")`: returns all `gpus` (caller decides auto-fit vs aggregate).
     - `strings.HasPrefix(spec, "name:")`: case-insensitive substring match against `GPUDevice.Name`; error if none match.
     - Comma-separated numeric indices (e.g. `"0"` or `"0,1"`): match by `GPUDevice.Index`; error if any index is missing or duplicated.
     - Otherwise exact match against `GPUDevice.UUID` (case-insensitive); error if not found.

2. **NVIDIA collector (`internal/telemetry/nvidia.go`):**
   - Query `nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.used,memory.free --format=csv,noheader,nounits`.
   - Keep `ParseNvidiaSMI(out []byte)` accepting BOTH the new 6-column format (`index,uuid,name,total,used,free`) AND the legacy 3-column format (`total,used,free`, assigning sequential `Index: 0, 1, ...`, `Vendor: "nvidia"`) so existing tests/fixtures continue to work.
   - Sort `GPUs` by `Index` ascending.

3. **AMD collector (`internal/telemetry/amd.go`):**
   - In `ReadAMDSysfs(root)`:
     - Match only directories matching `^card[0-9]+$` (ignore connector entries like `card0-DP-1`).
     - Sort matched cards by numeric card index ascending.
     - Read optional `unique_id` (UUID) and `product_name` (or `uevent` `PCI_SLOT_NAME`) if present; populate `GPUDevice` per card with `Index` (0-based sequential or card number parsed from `cardN`), `Vendor: "amd"`, `VRAMTotalMB`, `VRAMUsedMB`, `VRAMFreeMB = max(0, total-used)`.
   - In `ParseAMDSMIJSON(data)`:
     - Populate `GPUs []GPUDevice` (one per GPU found).
     - Fix unit parsing in `numberFromAny` / new `sizeMiBFromAny(v any) (int64, bool)`:
       - String values with unit suffix (case-insensitive):
         - `gib` / `gb`: `int64(val * 1024)`
         - `mib` / `mb`: `int64(val)`
         - `kib` / `kb`: `int64(val / 1024)`
         - `b` or raw integer > `1<<20`: `int64(val / (1024 * 1024))`
         - raw numeric <= `1<<20` without unit: treat as MiB.
       - Numeric JSON values (`float64` / `json.Number`): if `> 1<<20`, divide by `1024*1024`; otherwise treat as MiB.
       - Never truncate `"16.5 GiB"` to `16 MiB` — `"16.5 GiB"` must yield `16896` MiB.

4. **Mixed-vendor `AutoCollector` + TTL cache (`internal/telemetry/telemetry.go`):**
   - Add `CacheTTL time.Duration` to `Options` (default `250 * time.Millisecond`; negative value disables caching for unit tests that want uncached reads).
   - In `gpu == "auto"` mode:
     - Probe BOTH `nvidia` and `amd`.
     - If both return GPUs, combine `GPUs` (re-index `0..N-1` or preserve vendor + assign global index `0..N-1` with original indices if single-vendor), set `GPUVendor = "mixed"`, `GPUAvailable = true`, and sum totals.
     - If only one succeeds, set `GPUVendor` to that vendor (`"nvidia"` or `"amd"`).
     - If neither succeeds, return `GPUVendor = "cpu"`, `GPUAvailable = false`.
   - Caching:
     - `Collect(ctx)` returns cached `Snapshot` if `time.Since(cachedAt) < cacheTTL` and last call succeeded.
     - Concurrent cache misses coalesce behind a single in-flight collection (`sync.Mutex` + `chan struct{}` wait, no external dependency needed) while respecting caller `ctx.Done()`.
     - `CollectFresh(ctx)` always performs a fresh collection and updates the cache.
     - Return a deep copy of `Snapshot` (`GPUs` slice cloned) so callers cannot mutate cached state.

## Owns
- `internal/telemetry/telemetry.go`
- `internal/telemetry/nvidia.go`
- `internal/telemetry/amd.go`
- `internal/telemetry/telemetry_test.go`

## Touches
- None outside `Owns`.

## Acceptance
- proof: `go test -race -count=1 -v ./internal/telemetry/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests in `internal/telemetry/telemetry_test.go` must cover:
  1. `ParseNvidiaSMI` 6-column heterogeneous GPUs (e.g. A4500 20470 MiB + 1660S 6144 MiB) -> `len(GPUs) == 2`, exact per-GPU fields, and aggregate sum.
  2. `ParseNvidiaSMI` legacy 3-column format backwards compatibility.
  3. `ReadAMDSysfs` ignores `card0-DP-1` connectors, sorts `card0`/`card1`, populates `GPUs`.
  4. `ParseAMDSMIJSON` with `"16.5 GiB"`, `"16368 MiB"`, `"17179869184 B"`, and raw byte integers -> exact MiB values.
  5. `AutoCollector` in `auto` mode on a mixed NVIDIA+AMD mock host returns both GPUs with `GPUVendor == "mixed"`.
  6. `AutoCollector` TTL cache coalesces 10 concurrent `Collect()` calls into 1 runner invocation, and `CollectFresh()` bypasses the cache.
  7. `ResolveGPUs` handles `""`, `"auto"`, `"0"`, `"0,1"`, `"GPU-uuid"`, `"name:A4500"`, and rejects invalid index/UUID/duplicates.

## Out of scope
- Config YAML fields for `models[].gpu` (handled in `T02`).
- Per-GPU admission/eviction logic (handled in `T04`).
- Updating `doctor` output for per-GPU details (handled in `T03`).
