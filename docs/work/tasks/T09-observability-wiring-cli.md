---
id: T09
title: Race-free Prometheus collector, extended metrics, OTel status, full app wiring, CLI, and README
status: done
depends: T01 T02 T03 T04 T05 T06 T07 T08
delegation: worker
wave: 4
---
## Goal
Fix the Prometheus `/metrics` scrape race, widen swap/queue latency buckets for real 30–180s GPU cold starts, add full VRAM/RAM/in-flight/queued/request/lease-reserved metrics, record HTTP status & error status on OTel spans, wire every T01–T08 feature cleanly inside `internal/app/app.go`, fix graceful shutdown and CLI ergonomics in `cmd/scheduler/main.go`, and update `README.md`.

## Decisions
Implements **D11** and integrates **D1–D10** end-to-end (`docs/plan/decisions.md`).

1. **Race-free Prometheus collector & extended metrics (`internal/obs/metrics.go`):**
   - Remove `m.modelState.Reset()` inside `/metrics` handler!
   - Implement a custom `prometheus.Collector` (`stateCollector`) registered on `m.registry` whose `Collect(ch chan<- prometheus.Metric)` calls snapshot callbacks and emits `prometheus.MustNewConstMetric` safely without mutating shared `GaugeVec` state:
     - `scheduler_model_state{model,state}` (`1` for current state)
     - `scheduler_model_in_flight{model}`
     - `scheduler_model_queued{model}`
     - `scheduler_active_leases`
     - `scheduler_lease_reserved_vram_mb`
     - `scheduler_vram_total_mb{gpu,vendor}`, `scheduler_vram_used_mb{gpu,vendor}`, `scheduler_vram_free_mb{gpu,vendor}` (per GPU from cached telemetry snapshot; `gpu="0"`, `"1"`, or `"all"` if aggregate)
     - `scheduler_ram_available_mb`
   - Widen histogram buckets on `scheduler_swap_duration_seconds` and `scheduler_queue_wait_seconds` to:
     `[]float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300}`.
   - Add `scheduler_requests_total{model,priority,status}` counter + `ObserveRequest(model, priority string, statusCode int)` method.
   - Keep `Handler(...)` clean and backwards-compatible (accept a `MetricsSnapshotter` or `MetricsSources` struct, or keep a thin wrapper if existing tests call `Handler(states, leases)`).

2. **OTel HTTP status & error recording (`internal/obs/otel.go`):**
   - Wrap `http.ResponseWriter` in `HTTPMiddleware` (implementing `http.Flusher` via `Unwrap() http.ResponseWriter` so `ReverseProxy` `FlushInterval: -1` SSE streaming continues working unbuffered!).
   - Capture status code (default `200`), set `attribute.Int("http.status_code", status)`, and call `span.SetStatus(codes.Error, http.StatusText(status))` when `status >= 400`.

3. **Full dependency wiring (`internal/app/app.go`):**
   - Pass `CacheTTL: cfg.Telemetry.CacheTTL.Duration()` to `telemetry.NewCollector`.
   - Build drivers for all engines including `config.EngineK8sPod` (`driver.NewK8sPodDriver`).
   - For `config.EngineProcess`: use `driver.NewSlogLineWriter(logger, mc.Name)` as `LogWriter` (no raw non-JSON interleaved stderr!), and wire `OnExit` to `mgr.HandleUnexpectedExit(mc.Name, err)` (via a late-bound closure or setter after `NewManager`).
   - For `config.EngineVLLMSleep`: pass `HealthPath`, `ReloadOnUnknownSleep`.
   - Pass `GPU`, `SleepL2TTL`, `MaxQueueDepth`, `CancelOrphanWakes` into `manager.ModelOptions`.
   - Configure `scheduler.Evictor` with `EvictionReleaseTimeout`, `MinActiveDuration`, `SetModelGPUResolver(mgr.ModelGPU)`, and `SetLeaseReserveByGPU(leases.ReservedVRAMMBForGPU)`.
   - Wire `mgr.SetRestingTargetSelector(evictor.ChooseRestingTarget)` and `mgr.SetAdmitter(evictor)`.
   - Wire `proxy.Options`: `SafetyMarginMB`, `MaxJSONBodyBytes`, `MaxMultipartBodyBytes`, `ModelAliases`, `ModelUpstream`, `ModelGPU`, `ModelPinned`, `CentralOnly`, and env-loaded `AuthOptions` (`os.Getenv(cfg.Server.Auth.APIKeysEnv)`, `AdminTokenEnv`, `Cluster.AuthTokenEnv`).
   - Wire Prometheus `Metrics` scrape sources to `mgr.Snapshots()`, `leases.Count()`, `leases.ReservedVRAMMB()`, and `collector.Collect(ctx)` (cached snapshot).

4. **CLI & graceful shutdown fixes (`cmd/scheduler/main.go`):**
   - **Fresh close timeout on shutdown:** After `srv.Shutdown(shutdownCtx)`, create a fresh `closeCtx, closeCancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Duration())` for `application.Close(closeCtx)` so slow SSE drain never causes immediate `SIGKILL` of engines.
   - **`vramsched lease` flags & resilience:**
     - Add `--gpu` (optional GPU target passed as `"gpu"` in `POST /v1/leases`).
     - Add `--acquire-timeout` (default `5m`, replaces hardcoded `30s` HTTP timeout on lease acquisition; use a separate `10s` client for quick renew/delete calls).
     - Add `--token` / `VRAMSCHED_ADMIN_TOKEN` env support for `Authorization: Bearer` on `status` and `lease` commands.
     - If lease renew receives HTTP `404` (e.g. scheduler restarted), print a prominent warning to stderr (and optionally attempt one re-acquire if `--reacquire`? Keep simple: log clear warning `"WARNING: lease lost on scheduler (HTTP 404)"` rather than silently ignoring).
   - **Optional CLI subcommand or flag for manual model control:**
     - Add `vramsched model <wake|sleep|unload> <model-name> [--scheduler URL] [--level 1|2]` calling `POST /api/v1/models/{id}/{action}` (reads `VRAMSCHED_ADMIN_TOKEN` if set).

5. **Documentation (`README.md`):**
   - Update `README.md` to document:
     - Per-GPU targeting (`models[].gpu`, `vramsched lease --gpu`),
     - `k8s_pod` engine,
     - New OpenAI endpoints, aliases & `upstream_model`,
     - Auth env variables (`api_keys_env`, `admin_token_env`, `cluster.auth_token_env`),
     - Manual model control (`vramsched model wake/sleep/unload`),
     - Updated Prometheus metrics list.

## Owns
- `internal/obs/metrics.go`
- `internal/obs/otel.go`
- `internal/obs/obs_test.go`
- `internal/app/app.go`
- `cmd/scheduler/main.go`
- `README.md`

## Touches
- `internal/proxy/proxy.go`: call `p.metrics.ObserveRequest(model, pri.String(), status)` if not already wired in `T08` (small 5-line hook).

## Acceptance
- proof: `go vet ./... && go test -race -count=1 ./... && go build ./...`
- proof: `gofmt -l .` (must output nothing)
- Unit tests in `internal/obs/obs_test.go` must cover:
  1. 16 concurrent `/metrics` scrapes while model states mutate -> zero race warnings under `-race`, valid Prometheus exposition containing `scheduler_model_state`, `scheduler_model_in_flight`, `scheduler_vram_free_mb`, `scheduler_lease_reserved_vram_mb`, and histogram bucket `le="180"`.
  2. `HTTPMiddleware` records `http.status_code`, sets `codes.Error` on `503`, and preserves `http.Flusher` (unwrapped `ResponseController.Flush()` succeeds).
- Orchestrator: run full live verification on `malunggay-ai` with RTX A4500 (GPU 0) + GTX 1660 SUPER (GPU 1) once `basalt-ampere-pi` finishes benchmarking (per-GPU independent scheduling, real GPU 1 eviction with GPU 0 idle, concurrent wake OOM prevention, `inFlight` SSE protection, `vramsched lease --gpu 0`).

## Out of scope
- Implementing individual T01–T08 internals (already completed in earlier tasks).
- Pushing to remote or deploying to production k3s (requires human go).
