---
id: T03
title: Process crash detection, structured subprocess logging, and vllm_sleep hardening
status: done
depends: T01 T02
delegation: worker
wave: 2
---
## Goal
Make `ProcessDriver`, `SleepHTTPDriver`, and `doctor` resilient in production: detect unexpected subprocess exits immediately, pipe subprocess output cleanly through structured logging, remove the hardcoded 60s timeout and L2-recovery bug in `vllm_sleep`, and upgrade `doctor` to verify `/is_sleeping` and report per-GPU telemetry.

## Decisions
Implements driver & doctor parts of **D1, D6, D8, D11** (`docs/plan/decisions.md`).

1. **`ProcessDriver` crash detection & structured log writer (`internal/driver/process.go`):**
   - Add to `ProcessOptions`:
     - `OnExit func(err error)` (optional callback invoked when a process exits unexpectedly while `StateActive`, NOT during intentional `Release`/`Close` or startup failure).
   - Add exported helper `NewSlogLineWriter(logger *slog.Logger, modelID string) io.Writer`:
     - Buffers writes up to `\n`, emits each non-empty line via `logger.Info("engine output", "model", modelID, "line", line)` (truncated at 8 KiB per line), thread-safe with `sync.Mutex`.
   - In `startProcessLocked`:
     - Track a generation token or `stopping` flag under `stateMu` (set true inside `stopProcessLocked` before sending `SIGTERM`).
     - In the `cmd.Wait()` goroutine: after `d.waitErr = cmd.Wait(); close(done)`, acquire `stateMu`: if `d.state == StateActive` and `!stopping`, set `d.state = StateUnloaded`, `d.endpoint = ""`, `d.port = 0`, release `stateMu`, and invoke `d.onExit(err)` asynchronously (so `OnExit` never deadlocks on `d.stateMu` or `d.opMu`).
   - In `Acquire`: if `d.getState() == StateActive`, double-check `done` channel is not closed before returning cached endpoint; if already closed, transition to `StateUnloaded` and restart cleanly.

2. **`SleepHTTPDriver` hardening (`internal/driver/vllm_sleep.go`):**
   - Add to `SleepHTTPOptions`:
     - `HealthPath string` (default `"/health"`).
     - `HealthInterval time.Duration` (default `200 * time.Millisecond`).
     - `ReloadOnUnknownSleep *bool` (default `true`).
   - **Remove hardcoded 60s `http.Client.Timeout`:** When `opts.Client == nil`, create `&http.Client{Timeout: 0}` so requests obey `ctx` deadline (i.e. `startup_timeout`, which may be 3–5 minutes for 30B+ Level 2 `reload_weights`). Use a bounded 5s sub-context only for quick `State()` / `isSleeping()` probes when caller `ctx` has no deadline.
   - **Track known vs unknown sleep level:**
     - Maintain `sleepLevel int` (`0` = active/unknown, `1` = known L1, `2` = known L2) AND `sleepLevelKnown bool`.
     - When `Release(ctx, target)` succeeds, set `sleepLevel` (`1` or `2`) and `sleepLevelKnown = true`.
     - When `Acquire(ctx)` runs:
       - If `!sleepLevelKnown` or `sleepLevel == 0`, probe `isSleeping(ctx)`. If `!sleeping`, return `d.endpoint, nil`.
       - Call `POST /wake_up`.
       - Determine if weight reload is needed: `needReload := sleepLevel == 2 || (!sleepLevelKnown && d.reloadOnUnknownSleep)`.
       - If `needReload`: call `POST /collective_rpc` (`{"method":"reload_weights"}`) and `POST /reset_prefix_cache`.
       - After wake completes, poll `GET <endpoint><healthPath>` until HTTP `2xx` or `ctx.Done()` (check immediately first so fast mocks add zero delay).
       - Set `sleepLevel = 0`, `sleepLevelKnown = true`.
   - Expose `SetSleepLevelKnownForTest` only if needed, or test via fresh `NewSleepHTTPDriver` against a mock server returning `{"is_sleeping": true}`.

3. **`doctor` upgrades (`internal/doctor/doctor.go`):**
   - GPU check: when `len(snap.GPUs) > 0`, list each GPU summary in the check detail (e.g. `gpu0(RTX A4500): 20000/20470MB free; gpu1(GTX 1660 SUPER): 5760/6144MB free`).
   - For `engine: vllm_sleep` models: in addition to probing `HealthPath`, probe `GET <endpoint>/is_sleeping` and verify HTTP 200 with a JSON body containing `"is_sleeping"` boolean; FAIL with clear message (`sleep mode not enabled: enable VLLM_SERVER_DEV_MODE=1 and --enable-sleep-mode`) if 404/405/invalid JSON.
   - For `engine: k8s_pod` models: add a check verifying `k8s_pod.kubeconfig` exists (if set) or in-cluster SA token `/var/run/secrets/kubernetes.io/serviceaccount/token` exists (WARN if neither in local dev, OK if found).

## Owns
- `internal/driver/process.go`
- `internal/driver/process_test.go`
- `internal/driver/vllm_sleep.go`
- `internal/driver/vllm_sleep_test.go`
- `internal/doctor/doctor.go`
- `internal/doctor/doctor_test.go`

## Touches
- None outside `Owns`.

## Acceptance
- proof: `go test -race -count=1 -v ./internal/driver/... ./internal/doctor/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests must cover:
  1. `ProcessDriver`: kill running child with `SIGKILL` after `Acquire()` succeeds -> state transitions to `StateUnloaded`, `OnExit` fires once, subsequent `Acquire()` spawns a fresh healthy process on a new port.
  2. `ProcessDriver`: intentional `Release()` / `Close()` does NOT trigger `OnExit`.
  3. `NewSlogLineWriter`: splits multi-line chunks cleanly and handles partial lines without panic under `-race`.
  4. `SleepHTTPDriver`: fresh driver pointing at a mock server reporting `{"is_sleeping": true}` with default `ReloadOnUnknownSleep=true` calls `/wake_up` -> `/collective_rpc` (`reload_weights`) -> `/reset_prefix_cache` -> `/health`.
  5. `SleepHTTPDriver`: with `ReloadOnUnknownSleep=false`, fresh sleeping server only calls `/wake_up` -> `/health`.
  6. `SleepHTTPDriver`: wake obeys caller `ctx` (does not have a 60s hardcoded client timeout; verified with `d.client.Timeout == 0` or test).
  7. `doctor`: `vllm_sleep` model fails check when `/is_sleeping` returns 404 and passes when `/health` + `/is_sleeping` return 200; per-GPU details appear in GPU check detail.

## Out of scope
- Wiring `OnExit` into `Manager` FSM (`T05`).
- Wiring `NewSlogLineWriter` into `app.go` (`T09`).
- Implementing `k8s_pod` driver runtime (`T06`).
