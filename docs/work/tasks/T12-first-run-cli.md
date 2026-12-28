---
id: T12
title: First-run CLI — version, serve --demo, init
status: ready
depends: T11
delegation: worker
wave: 2
---
## Goal
A stranger runs one command (`vramsched serve --demo`) and gets a streaming OpenAI endpoint + status with zero
YAML; `vramsched init` writes a working config.yaml with real GPU indices/VRAM budgets; `vramsched version`
reports the installed build.

## Decisions
- D13 (demo), D14 (init), D15 (version). Read `docs/plan/decisions.md` and the CLI transcripts in
  `docs/plan/architecture.md` (match them).
- **version**: `var version = "dev"` and `var commit = "none"` at package level in main.go (GoReleaser ldflags
  target these exact names). `vramsched version` prints `vramsched <version> (<commit>) <runtime.Version()>`;
  top-level `--version`/`-v` prints the same and exits 0. Update printUsage.
- **serve --demo**: bool flag. If `--demo` AND `--config` was explicitly set (detect via `fs.Visit`) →
  exitError code 2, message `--demo and --config are mutually exclusive`. Otherwise skip config.Load and use
  `config.DemoConfig()`. After successful start, log the banner (exact lines from the architecture transcript:
  UI/status URLs + sample curl). Demo uses the normal app.Build path — no app.go changes in this task
  (the /status demo flag is T18, per D25.8).
- **config.DemoConfig()** (new `internal/config/demo.go`): returns `*Config` with `Demo: true` and exactly:
  server :8080 defaults (MaxJSONBodyMB 32, MaxMultipartBodyMB 256, SSEKeepaliveInterval 5s);
  telemetry gpu `none`, require_telemetry false; scheduler sweep_interval 5s, safety_margin_mb 0,
  max_queue_depth 8, min_active_duration 0s, cancel_orphan_wakes true, defaults otherwise;
  models `demo-small` (mock, vram_mb 2048, host_ram_mb 2048, idle_ttl 30s, startup_timeout 30s, gpu "auto",
  aliases ["small"], mock wake_delay 750ms sleep_delay 150ms stream_token_delay 10ms) and
  `demo-large` (mock, vram_mb 6144, host_ram_mb 6144, idle_ttl 30s, startup_timeout 30s, gpu "auto",
  aliases ["large"], mock wake_delay 2500ms sleep_delay 200ms stream_token_delay 20ms);
  modes `demo` {alias local-demo, default small, keep_warm true, options {small: demo-small, large: demo-large}}.
  Build it by parsing an embedded YAML constant through `Parse` (guarantees defaults+validation apply) or by
  constructing the struct + calling the same default/validation helpers — either way the result must pass the
  full validator. Unit-test it.
- **init** (new `internal/config/generate.go` + `runInit` in main.go): flags `-o`/`--output` (default
  `config.yaml`), `--force`. Non-interactive. Probing lives in `runInit` (cmd): `telemetry.NewCollector` with
  GPU "auto" and default paths, `Collect` under a 5s context (same pattern as doctor.go); probe failure is a
  WARNING, not an error (GPU-less path). The pure generator is:
  ```go
  type GPUInfo struct { Index int; Name string; TotalMB int64 }
  type ProbeResult struct { GPUs []GPUInfo; MemAvailableMB, MemTotalMB int64 }
  func Generate(probe ProbeResult) ([]byte, error)
  ```
  - Per detected GPU: model `mock-gpu<N>`, engine mock, `gpu: "<index>"`,
    `vram_mb = max(512, ((total-512)/128)*128)` (integer math), host_ram_mb = vram_mb, idle_ttl 5m,
    mock wake_delay 250ms.
  - No GPUs: telemetry.gpu `none` + one model `local-mock` (vram_mb 4096, gpu "auto").
  - Render via `text/template` (comments must survive; yaml.Marshal drops them): full skeleton with
    server/observability/telemetry/scheduler defaults, the mock models, a commented modes example, and commented
    vllm_sleep / process / k8s_pod model examples (copy shapes from config.example.yaml). MemAvailable goes in
    a header comment. Output must pass `config.Load`.
  - Overwrite guard: output exists && !force → exit 1 `vramsched: <path> already exists; use --force to overwrite`,
    file untouched. Write 0644. Print the detected-hardware summary (transcript in architecture.md).
- `run()` dispatch: add cases "init", "version"; serve flag wiring; usage text.

## Owns
- `cmd/scheduler/main.go`
- `cmd/scheduler/main_test.go` (new)
- `internal/config/demo.go` (new)
- `internal/config/demo_test.go` (new)
- `internal/config/generate.go` (new)
- `internal/config/generate_test.go` (new)

## Touches
- none outside Owns. config.go schema fields come from T11 (already on the base); do not edit config.go.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/config -run 'TestDemoConfig|TestGenerate' -v && go test -race ./cmd/scheduler -v`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build -o /tmp/vramsched-t12 ./cmd/scheduler && /tmp/vramsched-t12 version && { /tmp/vramsched-t12 serve --demo --config x.yaml; test $? -eq 2; }`
  (a built binary, not `go run` — go run remaps child exit codes; gcc PATH needed for cgo)
- Tests: DemoConfig passes validation + exact field values; Generate with a stubbed CommandRunner (2 NVIDIA GPUs
  via CSV) → config.Load succeeds, budgets/index correct; GPU-less path; overwrite guard (function-level);
  init output round-trips. main_test.go: version output, --demo/--config exclusion exit 2.

## Orchestrator checks
- Orchestrator: live `serve --demo` on this GPU-less-safe path + curl SSE stream + /status (T15 adds demo flag);
  `init` on malunggay-ai (2 real GPUs) then `doctor --config` on the output.
## Out of scope
- /status demo:true + app wiring (T18), status --watch (T17), release CI (T14), docs (T21).
