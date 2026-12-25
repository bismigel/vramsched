---
id: T02
title: Config schema extensions for per-GPU targeting, eviction tuning, aliases, limits, and auth
status: done
depends: none
delegation: worker
wave: 1
---
## Goal
Extend the strict YAML configuration schema and validator in `internal/config` so all v2 features (per-GPU targeting, eviction release timeout, anti-thrash cooldown, two-stage L2 TTL, orphan-wake cancellation, queue depth cap, request size limits, model aliases/upstream rewriting, `k8s_pod` engine config, and env-backed optional auth) are strictly validated with safe backwards-compatible defaults.

## Decisions
Implements schema and validation rules for **D2, D4, D5, D6, D8, D9, D10** (`docs/plan/decisions.md`).

1. **New engine type (`internal/config/config.go`):**
   - Add `EngineK8sPod EngineType = "k8s_pod"`.

2. **Server config additions (`ServerConfig`):**
   - `MaxJSONBodyMB int64 `yaml:"max_json_body_mb"`` (default `32`, must be `> 0`).
   - `MaxMultipartBodyMB int64 `yaml:"max_multipart_body_mb"`` (default `256`, must be `> 0`).
   - `Auth AuthConfig `yaml:"auth"``:
     ```go
     type AuthConfig struct {
         APIKeysEnv    string `yaml:"api_keys_env"`
         AdminTokenEnv string `yaml:"admin_token_env"`
     }
     ```
     - Validate that env var names, if non-empty, match `^[A-Za-z_][A-Za-z0-9_]*$` (prevents accidentally pasting a raw secret token into YAML instead of an env var name!).

3. **Cluster config additions (`ClusterConfig`):**
   - `AuthTokenEnv string `yaml:"auth_token_env"`` (same env var name regex validation if non-empty).

4. **Scheduler config additions (`SchedulerConfig`):**
   - `EvictionReleaseTimeout Duration `yaml:"eviction_release_timeout"`` (default `15s`, must be `> 0`).
   - `MinActiveDuration Duration `yaml:"min_active_duration"`` (default `0s`, must be `>= 0`).
   - `CancelOrphanWakes *bool `yaml:"cancel_orphan_wakes"`` (default `true`; provide helper `func (s SchedulerConfig) CancelOrphanWakesEnabled() bool`).
   - `MaxQueueDepth int `yaml:"max_queue_depth"`` (default `0` meaning unlimited; must be `>= 0`).

5. **Telemetry config additions (`TelemetryConfig`):**
   - `CacheTTL Duration `yaml:"cache_ttl"`` (default `250ms`, must be `>= 0`).

6. **Model config additions (`ModelConfig`):**
   - `GPU string `yaml:"gpu"`` (optional; trimmed; if non-empty, validate syntax: `"auto"`, `"name:<non-empty>"`, comma-separated non-negative ints without duplicates like `"0"` or `"0,1"`, or non-whitespace UUID string).
   - `SleepL2TTL Duration `yaml:"sleep_l2_ttl"`` (optional; if unset, defaults to `IdleTTL`; if explicitly set, must be `> 0`).
   - `Aliases []string `yaml:"aliases"`` (optional; each alias trimmed non-empty; aliases must be globally unique across all model names AND all other aliases).
   - `UpstreamModel string `yaml:"upstream_model"`` (optional; trimmed).
   - `ReloadOnUnknownSleep *bool `yaml:"reload_on_unknown_sleep"`` (only valid for `vllm_sleep`, defaults to `true`; helper `ReloadOnUnknownSleepEnabled() bool`).
   - `K8sPod *K8sPodConfig `yaml:"k8s_pod"`` (only valid for `engine: k8s_pod`, required when `engine == k8s_pod`):
     ```go
     type K8sPodConfig struct {
         Namespace       string            `yaml:"namespace"`         // default "default"
         PodNamePrefix   string            `yaml:"pod_name_prefix"`   // default "vramsched-" + sanitized model name
         Image           string            `yaml:"image"`             // required
         Command         []string          `yaml:"command"`
         Args            []string          `yaml:"args"`
         Env             map[string]string `yaml:"env"`
         ContainerPort   int               `yaml:"container_port"`    // default 8000, 1..65535
         RuntimeClass    string            `yaml:"runtime_class"`     // e.g. "nvidia"
         NodeName        string            `yaml:"node_name"`
         ServiceAccount  string            `yaml:"service_account"`
         Kubeconfig      string            `yaml:"kubeconfig"`        // empty = in-cluster
         Labels          map[string]string `yaml:"labels"`
         VolumeMounts    []K8sVolumeMount  `yaml:"volume_mounts"`
         GPUEnvVar       string            `yaml:"gpu_env_var"`       // default "NVIDIA_VISIBLE_DEVICES"
         GPUEnvValue     string            `yaml:"gpu_env_value"`     // optional override; defaults to model.GPU if numeric/UUID
     }
     type K8sVolumeMount struct {
         Name      string `yaml:"name"`       // required
         PVCName   string `yaml:"pvc_name"`   // mutually exclusive with HostPath
         HostPath  string `yaml:"host_path"`
         MountPath string `yaml:"mount_path"` // required, starts with /
         ReadOnly  bool   `yaml:"read_only"`
     }
     ```
   - Strict engine cross-validation:
     - `k8s_pod` block rejected on `mock`, `vllm_sleep`, `process`, `pinned`.
     - `engine: k8s_pod` rejects `pinned: true`, `endpoint`, `command`, `mock`; requires `k8s_pod.image != ""`, valid `container_port` (`1..65535`), valid `volume_mounts` (each has `name`, `mount_path` starting with `/`, and exactly one of `pvc_name` or `host_path`).
     - `reload_on_unknown_sleep` rejected on engines other than `vllm_sleep`.
   - Note: `ModelConfig.validate` must check `m.K8sPod != nil` and `m.ReloadOnUnknownSleep != nil` cleanly.

7. **Update `config.example.yaml`:**
   - Document the new fields with safe defaults (keeping existing example config valid under `config.Load`).

## Owns
- `internal/config/config.go`
- `internal/config/config_test.go`
- `config.example.yaml`

## Touches
- None outside `Owns`.

## Acceptance
- proof: `go test -race -count=1 -v ./internal/config/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests in `internal/config/config_test.go` must cover:
  1. Existing configs still load with expected defaults (`max_json_body_mb=32`, `max_multipart_body_mb=256`, `eviction_release_timeout=15s`, `cache_ttl=250ms`, `cancel_orphan_wakes=true`, `sleep_l2_ttl == idle_ttl`).
  2. Auth env validation rejects literal secrets like `Bearer sk-123` or `secret-with-dash` and accepts `VRAMSCHED_API_KEYS`.
  3. Alias uniqueness catches alias colliding with another model name or another model's alias.
  4. `gpu` syntax validation accepts `""`, `"auto"`, `"0"`, `"0,1"`, `"name:A4500"`, `"GPU-1234"` and rejects `"0,0"`, `"-1"`, `"name:"`.
  5. `engine: k8s_pod` validates required `image`, `volume_mounts` mutual exclusivity (`pvc_name` vs `host_path`), and rejects `k8s_pod` on `process`/`mock`/`pinned`/`vllm_sleep`.
  6. `config.example.yaml` loads cleanly with `config.Load("config.example.yaml")`.

## Out of scope
- Implementing the `k8s_pod` driver itself (`T06`).
- Implementing auth middleware (`T08`) or eviction logic (`T04`).
