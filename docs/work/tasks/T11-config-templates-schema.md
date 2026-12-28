---
id: T11
title: Config schema — templates, demo flag, SSE keepalive interval
status: ready
depends: none
delegation: worker
wave: 1
---
## Goal
Config authors can define shared `templates:` and reference them from models (`template: llama-cuda-pod`),
cutting k8s_pod/process boilerplate. The schema also gains the two fields later tasks consume: `Config.Demo`
(internal, set by `--demo`) and `server.sse_keepalive_interval`. Existing configs parse byte-for-byte unchanged.

## Decisions
- D18 (templates), D13 (Demo flag), D20 (keepalive interval). Read `docs/plan/decisions.md` rows D13/D18/D20.
- `Config.Templates map[string]ModelConfig` `yaml:"templates"`; `ModelConfig.Template string` `yaml:"template"`.
- `Config.Demo bool` `yaml:"-"` (a `demo:` key in YAML must be rejected by KnownFields).
- `ServerConfig.SSEKeepaliveInterval Duration` `yaml:"sse_keepalive_interval"`; default **5s** when unset;
  `0s` allowed (disables keepalive); negative rejected.
- Resolution happens in `Parse` **after decode + trailing-doc check, BEFORE applyDefaults** (so SleepL2TTL
  defaults to the merged IdleTTL, k8s_pod PodNamePrefix derives from merged Name, warmup defaults apply to the
  merged result), and before Validate: for each model with `Template != ""`,
  merge template→model (rules below), then validate the merged result with the existing engine-specific rules.
  Unknown template name → error `model %q references unknown template %q`. A `template:` key inside a templates
  entry → error `templates[%q]: template field is not allowed in a template` (no nesting). Template entries themselves: `name`/`engine` optional, no engine-specific validation
  (that runs on merged models); unknown YAML fields still rejected (same struct, KnownFields).
- Merge rules (model wins only when "set"):
  - strings/ints/bool scalars (`Name`, `Engine`, `Pinned`, `Endpoint`, `VramMB`, `HostRAMMB`, `HealthPath`, `GPU`,
    `UpstreamModel`, `APIKeyEnv`): model value if non-zero, else template value. (Document: `pinned: false` cannot
    override a template's `pinned: true` — zero value is indistinguishable from unset.)
  - `Duration` fields (`IdleTTL`, `SleepL2TTL`, `StartupTimeout`, `ShutdownTimeout`): model if `IsSet()`, else template.
  - `*bool` (`ReloadOnUnknownSleep`), `*WarmupConfig` (`Warmup`), `*K8sPodResources`: model if non-nil (wholesale
    replace, no deep merge), else template.
  - maps (`Env`, `NodeSelector`, `DefaultParams`): union, model keys win. `DefaultParams` merges top-level keys only.
  - slices (`Command`, `Aliases`): model replaces wholesale when non-empty, else template's.
  - `Mock` (struct of Durations): field-wise `IsSet()` merge.
  - `K8sPod *K8sPodConfig`: model nil → deep copy of template's; both set → field-wise: strings/int non-zero wins,
    `*bool` non-nil wins, maps union (model wins), slices (`Command`, `Args`, `VolumeMounts`) model replaces when
    non-empty, `Resources` model-if-non-nil wholesale.
  - All merged maps/slices/pointers must be **deep-copied** so models never share mutable state with a template.
- After resolution `model.Template` stays set (introspection) and `Config.Templates` stays populated (the map is
  NOT cleared); nothing at runtime reads either. T19's Diff ignores Templates and compares resolved models.
  `app`/`manager` unchanged.
- `config.example.yaml`: add a `templates:` section with `llama-cuda-pod` (k8s_pod defaults: namespace,
  runtime_class nvidia, volume_mounts model-store PVC, node_name, labels) and one new model
  `qwen2.5-7b-cuda-pod` (`engine: k8s_pod`, `template: llama-cuda-pod`, image + vram_mb + gpu overrides only).
  Add `sse_keepalive_interval: 5s` with a comment under `server:`. Example must still pass `TestLoadExampleConfig`.

## Owns
- `internal/config/config.go`
- `internal/config/templates.go` (new — merge/resolution logic)
- `internal/config/templates_test.go` (new)
- `internal/config/config_test.go`
- `config.example.yaml`

## Touches
- none outside Owns. Do NOT edit app/proxy/cmd — later tasks consume the new fields.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/config -run 'TestTemplates|TestLoadExampleConfig|TestParse' -v`
- Tests must cover: scalar/duration/*bool precedence; map union; slice replace; k8s_pod field-wise merge incl.
  volume_mounts replace and resources wholesale; deep-copy (mutating one resolved model's env does not touch the
  template or a sibling model); unknown ref error names model+template; nesting rejected; unknown field in a
  template rejected; `demo:` YAML key rejected; sse interval default 5s / 0s allowed / negative rejected;
  a pre-v3 config (no templates) parses identically.

## Orchestrator checks
- Orchestrator: review merge table against D18; run example-config doctor.
## Out of scope
- DemoConfig()/init (T12), SSE behavior (T15), reload diff (T19). Schema fields only here.
