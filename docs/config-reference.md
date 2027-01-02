# Configuration reference

Full YAML reference, state machine, engine drivers, hot reload, and admission behavior for `vramsched`. See [`config.example.yaml`](../config.example.yaml) for a complete working example. Back to [`README.md`](../README.md).

## Configuration

Strict YAML: unknown fields, duplicate model names, invalid engine-specific options, and multiple YAML documents are rejected. See [`config.example.yaml`](../config.example.yaml).

Important top-level sections:

- `server`: listen address, header/shutdown timeouts, `max_json_body_mb` (default 32), `max_multipart_body_mb` (default 256), `sse_keepalive_interval` (default `5s`; `0s` disables SSE keepalives and restores legacy blocking behavior), `config_watch` (default `false`), `config_watch_interval` (default `2s`; explicit values must be at least `500ms`), `hide_inactive_mode_models` (default `false`; when true, `/v1/models` omits inactive mode option models and their aliases and public mode objects expose only the active option), optional env-name `auth` (`api_keys_env`, `admin_token_env`)
- `observability`: service name, OTLP endpoint/headers, Prometheus metrics path
- `telemetry`: `gpu: auto|nvidia|amd|none`, `nvidia_smi_path`, `amd_gpu_sysfs_root`, `meminfo_path`, `cache_ttl` (default 250ms; `0s` disables), `require_telemetry`
- `scheduler`: sweep interval, eviction poll interval, `eviction_release_timeout` (default 15s), safety margin, RAM buffer, lease TTLs, `min_active_duration`, `cancel_orphan_wakes`, `max_queue_depth`, optional `mode_state_file`
- `cluster`: node agent / central scheduler settings, including `central_only: true` for a GPU-less central scheduler and env-name `auth_token_env`
- `templates`: reusable partial model definitions referenced by `models[].template` (see below)
- `models`: per-model `engine`, `vram_mb`, `host_ram_mb`, `idle_ttl`, `sleep_l2_ttl`, `startup_timeout`, `shutdown_timeout`, `health_path`, `node_selector`, `gpu`, `aliases`, `upstream_model`, `api_key_env` (env var name for a backend `Authorization: Bearer` key), `default_params`, `warmup`, `reload_on_unknown_sleep`, `k8s_pod`, driver-specific fields
- `modes`: switchable mutually exclusive model groups (see [`modes.md`](modes.md))
- `routes`: optional exact client-facing static and availability-based auto routes (see [`routes.md`](routes.md) and [`plan/auto-routes.md`](plan/auto-routes.md))

### Strict YAML rules

- Unknown keys are rejected at every level (`yaml.Decoder.KnownFields(true)`), including inside `templates:` and template references.
- Duplicate model names are rejected; aliases must not collide with model names, other aliases, or mode names/aliases.
- Invalid engine-specific options are rejected (for example top-level `command` on a `k8s_pod` model, or `k8s_pod:` on a non-`k8s_pod` model).
- Exactly one YAML document is accepted; empty files and trailing documents fail.
- Secrets are always environment-variable names (`server.auth.api_keys_env`, `server.auth.admin_token_env`, `cluster.auth_token_env`, `models[].api_key_env`), never literal token values.

### `templates:`

`templates:` is a top-level map of partial model definitions using the same strict fields as a model. A model opts in with `models[].template: <name>`; templates are resolved in `config.Parse` before defaults and engine-specific validation run, so runtime code only sees fully resolved models.

```yaml
templates:
  llama-cuda-pod:
    idle_ttl: 10m
    startup_timeout: 3m
    k8s_pod:
      namespace: default
      runtime_class: nvidia
      node_name: gpu-node-1
      volume_mounts:
        - name: models
          pvc_name: model-store
          mount_path: /models

models:
  - name: qwen2.5-7b-cuda-pod
    engine: k8s_pod
    template: llama-cuda-pod
    vram_mb: 16384
    gpu: "0"
    k8s_pod:
      image: ghcr.io/ggml-org/llama.cpp:server-cuda
```

Merge rules (D18):

- `name`/`engine` are optional in a template; a `template:` key inside a template is rejected (no nesting, no inheritance chains).
- Scalars and durations: the model wins when set (`Duration.IsSet()`, non-nil `*bool`, non-zero scalars).
- Maps (`env`, `node_selector`, `default_params`, `k8s_pod.labels`, `k8s_pod.annotations`): union, with model keys winning on collision.
- Slices (`command`, `aliases`, `args`, `volume_mounts`, and `k8s_pod.command`/`k8s_pod.args`): the model's non-empty slice replaces the template slice wholesale.
- The `k8s_pod` sub-struct merges field-wise (maps merge, non-empty slices replace, scalars model-wins).
- An unknown template name is an error naming both the model and the template.
- Engine-specific validation runs on the merged result.

### Routes

Routes are exact model identifiers with either a static target or an ordered candidate list. Static routes may set fallback: auto to try route:auto after the preferred target is unavailable. Auto routes use first-available selection: active candidates with no transition come first, followed by candidates that may need waking, with configured order breaking ties within each group. They may set wake_on_demand: false to skip unloaded models. Failed canonical models are not retried through another alias in the same request. See [the route contract](plan/auto-routes.md) for JSON/SSE behavior, multipart limits, and exhaustion errors.

### Hot reload

Reloadable config is `models`, `modes`, `routes`, and `templates`. Hot reload never kills in-flight work: models with `in_flight > 0` or `queued > 0` are never removed or hard-changed, and active streams/leases are untouched.

Triggers:

- `SIGHUP` on `vramsched serve` re-reads the startup config path in the background and logs the summary or the named conflicts. SIGHUP never shuts the daemon down.
- `POST /api/v1/admin/reload` (admin scope) does the same via HTTP and returns the summary or an OpenAI-shaped error.
- With `server.config_watch: true`, the startup YAML is polled at `server.config_watch_interval` (default `2s`). The watcher hashes the complete file contents, ignores modtime-only changes, and invokes the existing reload path once after a debounced content change. It does not reload at startup, and it never replaces the running config after a failed reload; a later content change retries. Read failures are logged on state transitions, and cancellation stops the watcher without shutting down the daemon.

```bash
# Reload via HTTP (admin token required when server.auth.admin_token_env is set)
curl -s -X POST http://127.0.0.1:8080/api/v1/admin/reload \
  -H "Authorization: Bearer $VRAMSCHED_ADMIN_TOKEN"

# Reload via signal
kill -HUP "$(pidof vramsched)"
```

Success response:

```json
{"reloaded":true,"added":[],"removed":[],"updated":["qwen2.5-7b-instruct"],"unchanged":2}
```

What applies live vs. what rejects with 409:

- **Reloadable sections**: `models`, `modes`, `templates`.
- **Immutable sections**: `server`, `observability`, `telemetry`, `scheduler`, `cluster`. A semantic change returns 409 naming the section (`strict reload requires restart`); restart vramsched to apply. In particular, changing `server.config_watch` or `server.config_watch_interval` requires a restart; hot reload cannot toggle the watch.
- **Per-model hard fields**: `engine`, `endpoint`, `command`, `env`, `args`, `gpu`, `vram_mb`, `host_ram_mb`, `pinned`, `node_selector`, `health_path`, `startup_timeout`, `shutdown_timeout`, `reload_on_unknown_sleep`, `mock.*`, `k8s_pod.*`. These may change only while the model is `Unloaded` with `in_flight=0` and `queued=0`; otherwise the reload is rejected with 409 naming model, field, and state.
- **Per-model soft fields**: `aliases`, `upstream_model`, `default_params`, `idle_ttl`, `sleep_l2_ttl`, `warmup`, `api_key_env`. These apply live and atomically.
- **Additions**: new drivers are built and validated before any mutation; a build/validation failure rejects the whole reload (409) and closes any pre-built drivers.
- **Removals**: a model may be removed only when `Unloaded` and unreferenced by the *new* `modes` and `routes` maps.
- **Modes**: the active option must still exist in the new options (otherwise 409: switch to `off` first); a mode mid-switch rejects the reload with 409 (`subject: <mode>, field: switching`); new modes start at their default with no auto-wake; `mode_state_file` selections are preserved when still valid.
- **Serialization**: reloads are serialized; a concurrent reload attempt returns 409 `reload_in_progress` immediately.
- Proxy alias/default-param/upstream/route maps swap via an `atomic.Pointer`; validated plans are applied atomically or rejected whole.

Reload errors are OpenAI-shaped `{error:{message,type,code,param,details}}` with HTTP 409. Codes: `reload_in_progress`, `demo_config` (`--demo` has no config file), `reload_unavailable`, `reload_invalid_config` (message includes the parse error), `reload_conflict` (with `details.conflicts`), `reload_driver_error` (names the model).

```json
{
  "error": {
    "message": "config reload rejected",
    "type": "invalid_request_error",
    "code": "reload_conflict",
    "param": null,
    "details": {
      "conflicts": [
        {
          "subject": "qwen2.5-7b-instruct",
          "field": "vram_mb",
          "reason": "hard change requires Unloaded",
          "state": "Active"
        },
        {
          "subject": "server",
          "reason": "requires restart"
        }
      ]
    }
  }
}
```

`field` and `state` are omitted when empty (`omitempty`). Section conflicts name the section as `subject`.

## State machine

Every model has exactly one FSM state:

| State | Meaning |
|---|---|
| `Unloaded` | no process/weights resident |
| `Starting` | waking/loading/spawning |
| `Active` | ready to serve |
| `SleepingL1` | weights offloaded to host RAM (vLLM level 1) |
| `SleepingL2` | weights discarded (vLLM level 2) |
| `Stopping` | shutting down toward `Unloaded` |

Concurrent `Acquire` calls coalesce behind a single wake goroutine; waiters are woken from a priority queue and respect their request context. `inFlight` is an atomic counter incremented while requests are active; eviction and sweeping skip any model with `inFlight > 0`.

## Engine drivers

### `vllm_sleep` (vLLM / Radiance)

Start vLLM with `VLLM_SERVER_DEV_MODE=1` and `--enable-sleep-mode`.

- `State()`: `GET /is_sleeping`
- `Release(SleepingL1)`: `POST /sleep?level=1`
- `Release(SleepingL2)` / `Release(Unloaded)`: `POST /sleep?level=2`
- `Acquire()`: `POST /wake_up`; if waking from known Level 2 (or an unknown sleep level when `reload_on_unknown_sleep: true`, the default), followed by:
  - `POST /collective_rpc` with `{"method":"reload_weights"}`
  - `POST /reset_prefix_cache`
- After wake, polls `health_path` until 2xx. Wake calls obey the model's `startup_timeout` (no 60s client cap).

### `process` (llama.cpp / Strata / Basalt)

- `${PORT}` is substituted in command arguments and env values.
- Starts the binary, polls `health_path` (default `/health`) until HTTP 200, then makes it active.
- On eviction/unload: `SIGTERM` to the process group, waits `shutdown_timeout`, then `SIGKILL`.
- Subprocess output is line-buffered and logged as structured `engine output` entries.
- If the child exits unexpectedly while `Active`, the driver resets to `Unloaded` and `Manager.HandleUnexpectedExit` updates the FSM immediately (next request restarts it).

### `k8s_pod` (native Kubernetes Pod lifecycle)

See [`k8s-pod.md`](k8s-pod.md) for the full driver reference, manifests, RBAC/NetworkPolicy/Ingress notes, and walkthrough.

### `pinned` (Whisper / TTS / embeddings)

`IsPinned() == true`, `Acquire()` returns the static endpoint immediately, `Release()` is a no-op, and the evictor/sweeper always skip it.

### `mock`

In-process loopback HTTP server supporting `/health`, `/v1/models`, and `/v1/chat/completions` (JSON and SSE), with configurable wake/sleep/stream delays for tests.

## VRAM telemetry, admission, and sweeping

- NVIDIA: `nvidia-smi --query-gpu=index,uuid,name,memory.total,memory.used,memory.free --format=csv,noheader,nounits` (legacy 3-column rows also parsed)
- AMD: `/sys/class/drm/card*/device/mem_info_vram_{total,used}` (connectors ignored), with `amd-smi monitor --json` fallback and proper B/KiB/MiB/GiB unit scaling
- Mixed-vendor `auto`: collects both NVIDIA and AMD cards, sets `gpu_vendor: mixed`, and exposes each device in `gpus`
- Host: `/proc/meminfo` **`MemAvailable`** (never `MemFree`)
- Caching: `telemetry.cache_ttl` (default 250ms) coalesces concurrent polls; `CollectFresh` bypasses the cache after evictions

Admission is serialized per GPU (or GPU group) in priority order (`interactive > warm > api > batch > FIFO`). Before waking a model:

1. Resolve the target GPU(s) from `models[].gpu`: `""`/`auto` selects the best-fitting single GPU (best-fit or reclaimable), numeric indices (e.g. `0`, `0,1`) select explicit devices, UUID or `name:<substr>` matches by identity/name.
2. Compute `need = vram_mb + safety_margin_mb` and effective available = live free VRAM − active lease reservations − VRAM reserved by models currently in `Starting`.
3. Check host RAM when `host_ram_mb > 0` (`MemAvailable >= host_ram_mb + ram_buffer_mb`), demoting `SleepingL1` models to `SleepingL2`/`Unloaded` if needed; otherwise fail with `ErrInsufficientRAM`.
4. If available is insufficient, evict the least-recently-used `Active` model on the target GPU (skipping pinned, in-flight, transitioning, zero-VRAM, and models younger than `min_active_duration` for non-interactive callers).
5. Choose resting target using host RAM (`MemAvailable >= host_ram_mb + ram_buffer_mb` -> `SleepingL1`, else `SleepingL2`/`Unloaded`).
6. Wait (bounded by `eviction_release_timeout`, default 15s) for the victim's VRAM to actually release before considering a second victim.
7. Fail fast with `ErrInsufficientVRAM` when the request exceeds the target GPU total or no evictable/transient models exist (for example, VRAM held by an external process like Basalt).
8. Transition the model to `Starting` while still holding the admission lock (via `OnAdmitted`), then wake it.

The background sweeper transitions idle models `Active -> SleepingL1` after `idle_ttl` (respecting live `MemAvailable`), then `SleepingL1 -> SleepingL2/Unloaded` after `sleep_l2_ttl` (defaults to `idle_ttl`). Pinned models and models with in-flight/queued requests are skipped.

## Security / auth

Auth is optional and disabled by default for local development. When enabled, tokens are read **only from environment variables** named in config (never literal YAML values):

```yaml
server:
  auth:
    api_keys_env: VRAMSCHED_API_KEYS       # comma/space-separated list
    admin_token_env: VRAMSCHED_ADMIN_TOKEN
cluster:
  auth_token_env: VRAMSCHED_CLUSTER_TOKEN
```

- Inference routes (`/v1/models*`, `/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/rerank`, `/v1/audio/*`): require an API key (or the admin token) when `api_keys_env` is set.
- Admin routes (`/status`, `/debug/telemetry`, `/v1/leases*`, `/api/v1/models/*/{wake,sleep,unload}`, `/api/v1/modes*`, `/api/v1/admin/reload`): require `admin_token_env` when set.
- Cluster routes (`/api/v1/nodes*`): require `cluster.auth_token_env` when set.
- `/healthz` and `/metrics` stay unauthenticated for probes/scrapers.
- `/ui` HTML is a public static asset containing no daemon data or token; every data/control request it makes goes to the admin-scoped routes above.

## GPU Lease API

For QLoRA, image generation, or batch jobs that need exclusive VRAM:

```bash
# acquire 18 GB on GPU 0 for 10 minutes
curl -s -X POST http://127.0.0.1:8080/v1/leases \
  -H 'Content-Type: application/json' \
  -d '{"vram_mb":18000,"gpu":"0","ttl":"10m","holder":"qlora-run","priority":"batch"}'

curl -s -X POST http://127.0.0.1:8080/v1/leases/<id>/renew \
  -H 'Content-Type: application/json' -d '{"ttl":"10m"}'

curl -s -X DELETE http://127.0.0.1:8080/v1/leases/<id>
curl -s http://127.0.0.1:8080/v1/leases
```

Acquiring a lease uses the same per-GPU admission controller to sleep/stop non-pinned LLM engines on the target GPU. Leases automatically expire if the holder misses its renewal TTL. On a `central_only` scheduler, lease requests are scored and forwarded to the best matching node agent, and subsequent get/renew/delete calls route to that owning agent. See [`cli.md`](cli.md) for the `vramsched lease` CLI wrapper.
