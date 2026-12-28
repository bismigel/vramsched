# vramsched

VRAM-aware, engine-agnostic local LLM scheduler and model-swapping gateway for heterogeneous `k3s` clusters (AMD ROCm + NVIDIA CUDA + CPU nodes).

It exposes an OpenAI-compatible HTTP gateway, keeps an explicit finite state machine per model, swaps models in/out of GPU memory with VRAM-aware LRU eviction, serves GPU leases for non-HTTP workloads (QLoRA, image generation, batch jobs), and routes multi-node requests through heartbeating node agents.

## Features

- **OpenAI-compatible proxy**: `/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/rerank`, `/v1/models`, `GET /v1/models/{id}`, `/v1/audio/transcriptions`, `/v1/audio/translations`, `/v1/audio/speech`
- **Model aliases, upstream rewriting, default params, and backend auth**: `models[].aliases` map friendly names to canonical models; `models[].upstream_model` rewrites the outgoing `"model"` field for JSON and multipart requests; `models[].default_params` injects per-model JSON defaults (sampling, `reasoning_effort`, `chat_template_kwargs`) without overriding caller fields; `models[].warmup` runs an optional post-`/health` warmup call; `models[].api_key_env` injects a backend `Authorization: Bearer` header (client tokens are stripped before reaching local engines)
- **Switchable modes**: `modes.<name>` groups mutually exclusive non-pinned models under a stable alias (`alias`, `default`, `keep_warm`, `auto_wake`, `options`); `POST /api/v1/modes/{name}` gates incoming requests with `503 Retry-After`, evicts other options to `Unloaded`, and wakes the target (or `off` to release the GPU); direct requests to inactive mode models fail with `409 Conflict`; optional `scheduler.mode_state_file` persists selection across restarts
- **Zero-buffering SSE**: `httputil.ReverseProxy` with `FlushInterval: -1`
- **Strict per-model FSM**: `Unloaded -> Starting -> Active -> SleepingL1/SleepingL2 -> Stopping -> Unloaded`
- **Thundering-herd coalescing**: N concurrent requests for a sleeping model trigger exactly one driver `Acquire()`
- **Per-GPU scheduling**: per-device telemetry (`GPUs[]`), model `gpu` targeting (index, `0,1`, UUID, `name:...`), per-GPU admission queues, per-GPU lease reservations, and cross-model priority admission (`interactive > warm > api > batch > FIFO`)
- **Priority + warm affinity queue**: `X-GPU-Priority: interactive|api|batch` (default `api`); `scheduler.max_queue_depth` enforces `429 Retry-After` under load
- **Atomic in-flight reference counting**: models with `inFlight > 0` are never slept, stopped, or evicted
- **Pending-`Starting` VRAM accounting & fail-fast admission**: concurrent wakes cannot overcommit; impossible/blocked requests fail immediately with `insufficient_capacity` instead of spinning; bounded post-eviction release wait avoids double-evictions; `min_active_duration` prevents thrash
- **Engine drivers**:
  - `mock`: in-process OpenAI-compatible mock server with SSE streaming
  - `vllm_sleep`: vLLM/Radiance `/is_sleeping`, `/sleep?level=1|2`, `/wake_up`, Level 2 `reload_weights` + `reset_prefix_cache`, post-wake `/health` wait, and safe reload on unknown sleep level
  - `process`: llama.cpp/Strata/Basalt subprocesses with `${PORT}` injection, `/health` polling, SIGTERM -> SIGKILL, structured line logging, and crash recovery (`OnExit` resets FSM to `Unloaded`)
  - `k8s_pod`: native Kubernetes Pod per model using stdlib HTTP (no `client-go`), direct Pod IP routing, kubeconfig or in-cluster auth, volume mounts (PVC/hostPath), `runtimeClassName`, container `resources` (`requests`/`limits`, including `nvidia.com/gpu`), `adopt_running` pod adoption across restarts, and GPU env injection
  - `pinned`: Whisper/TTS/embeddings passthrough, always active, never evicted
- **Live telemetry**: per-GPU NVIDIA (`index,uuid,name,memory.*`) and AMD (`mem_info_vram_*`, `amd-smi` JSON with unit scaling), mixed-vendor `auto` detection, Linux `/proc/meminfo` `MemAvailable` (never `MemFree`), and a coalesced 250ms TTL cache with `CollectFresh` bypass
- **VRAM/RAM-aware eviction**: LRU active models scoped to the target GPU, Level 1 vs Level 2 based on host `MemAvailable`, waits for live VRAM release
- **RAM-aware idle sweeper**: `Active -> SleepingL1` respects `MemAvailable`, with two-stage TTLs (`idle_ttl`, `sleep_l2_ttl`)
- **GPU Lease API**: create/renew/delete per-GPU leases with the same admission controller; automatic expiry; leases forwarded to the best node agent by central schedulers
- **Optional env-backed bearer auth**: separate inference, admin, and cluster token scopes; `/healthz` and `/metrics` stay public
- **CLI**: `serve`, `doctor`, `status`, `lease`, `model wake|sleep|unload`, `mode list|status|set`
- **Multi-node k3s**: node-agent DaemonSet heartbeats with per-GPU and lease-reservation data, placement scorer with optimistic in-flight penalties, dial-failure failover, and RBAC for `k8s_pod`
- **Observability**: W3C `traceparent` extraction/propagation, OTel spans (`scheduler.queue_wait`, `scheduler.evict`, `scheduler.wake_model`) with HTTP status/error status, race-free custom Prometheus collector at `/metrics`

## Quick start (single node, mock engine)

```bash
cd vramsched
go test -race ./...
go run ./cmd/scheduler serve --config config.example.yaml
```

```bash
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/v1/models

# non-stream
curl -s http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen2.5-7b-instruct","stream":false,"messages":[{"role":"user","content":"hi"}]}'

# SSE stream (chunks arrive unbuffered)
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'X-GPU-Priority: interactive' \
  -d '{"model":"qwen2.5-7b-instruct","stream":true,"messages":[{"role":"user","content":"hi"}]}'

# live status, telemetry, metrics
curl -s http://127.0.0.1:8080/status
curl -s http://127.0.0.1:8080/debug/telemetry
curl -s http://127.0.0.1:8080/metrics
```

The example config includes a `mock` model, a `vllm_sleep` model, a `process` model, and a `pinned` Whisper model. For local mock-only testing, remove or point the non-mock models at reachable services.

## Configuration

Strict YAML: unknown fields, duplicate model names, invalid engine-specific options, and multiple YAML documents are rejected. See [`config.example.yaml`](config.example.yaml).

Important top-level sections:

- `server`: listen address, header/shutdown timeouts, `max_json_body_mb` (default 32), `max_multipart_body_mb` (default 256), optional env-name `auth` (`api_keys_env`, `admin_token_env`)
- `observability`: service name, OTLP endpoint/headers, Prometheus metrics path
- `telemetry`: `gpu: auto|nvidia|amd|none`, `nvidia_smi_path`, `amd_gpu_sysfs_root`, `meminfo_path`, `cache_ttl` (default 250ms; `0s` disables), `require_telemetry`
- `scheduler`: sweep interval, eviction poll interval, `eviction_release_timeout` (default 15s), safety margin, RAM buffer, lease TTLs, `min_active_duration`, `cancel_orphan_wakes`, `max_queue_depth`
- `cluster`: node agent / central scheduler settings, including `central_only: true` for a GPU-less central scheduler and env-name `auth_token_env`
- `models`: per-model `engine`, `vram_mb`, `host_ram_mb`, `idle_ttl`, `sleep_l2_ttl`, `startup_timeout`, `shutdown_timeout`, `health_path`, `node_selector`, `gpu`, `aliases`, `upstream_model`, `api_key_env` (env var name for a backend `Authorization: Bearer` key), `reload_on_unknown_sleep`, `k8s_pod`, driver-specific fields

### State machine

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

Creates one Pod per model via the Kubernetes REST API (no `client-go`, no `kubectl`/port-forward):

```yaml
- name: qwen-4b-1660
  engine: k8s_pod
  gpu: "1"
  vram_mb: 4600
  startup_timeout: 3m
  k8s_pod:
    namespace: inference
    pod_name_prefix: vramsched-qwen-4b-1660
    image: ghcr.io/ggml-org/llama.cpp:server-cuda@sha256:...
    runtime_class: nvidia
    node_name: malunggay-ai
    container_port: 8000
    env: {}
    volume_mounts:
      - name: models
        pvc_name: models
        mount_path: /models
        read_only: true
```

- Auth: `k8s_pod.kubeconfig` if set, otherwise `KUBECONFIG`, otherwise in-cluster service account token/CA.
- `gpu` (index/UUID, not `auto`) defaults the injected GPU env (`gpu_env_var`, default `NVIDIA_VISIBLE_DEVICES`; override with `gpu_env_value`).
- `Acquire`: deletes any stale same-name Pod, creates the Pod, waits for `Running` + `podIP`, then polls `health_path`; fails fast on `Failed`/`Succeeded` or container `ImagePullBackOff`/`ErrImagePull`/`CreateContainerConfigError`/`CrashLoopBackOff`.
- `Release`: deletes the Pod with grace period derived from `shutdown_timeout` and waits until gone.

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

## Switchable modes

A mode groups mutually exclusive models (for example Qwen and Glimmer on one 20 GB A4500) under a stable alias that a gateway can keep pointing at:

```yaml
modes:
  a4500:
    alias: local-a4500
    default: qwen
    keep_warm: true
    auto_wake: true
    options:
      qwen: qwen4-35b-a3b
      glimmer: Muse-Glimmer-1.5-30B
```

- Every option must reference an existing **non-pinned** model in the same config; option name `off` is reserved for unloading the GPU, and a model may belong to at most one mode.
- Requests to the mode alias (or mode name) resolve to the active option's model id and rewrite the outgoing `model` field accordingly (plus any `models[].default_params`). Direct requests to an inactive mode option return `409 Conflict` so stray traffic cannot thrash the GPU.
- `keep_warm` (default `true`) exempts the currently active mode option from `idle_ttl` eviction; `auto_wake` (default `false`) pre-warms the active option on scheduler startup.
- `GET /api/v1/modes` / `GET /api/v1/modes/{name}` report the active option, active model, switching state, and live state of each option's model. While a switch is in flight they also include `switching_target_model`, `switching_phase`, `switching_since`, `switching_elapsed_seconds`, `switching_phase_elapsed_seconds`, and (once the target model has completed at least one wake) `wake_benchmark` / `eta_seconds`. The benchmark is an in-memory rolling average of the last 8 wake and warmup durations per model.
- `POST /api/v1/modes/{name}` with `{"option":"glimmer"}`, `{"model":"Muse-Glimmer-1.5-30B"}`, or `{"option":"off"}` (or `{"off":true}`) gates incoming mode requests with fast `503 Retry-After`, pre-checks in-flight/pinned models (`409 Conflict` without disturbing in-flight work), evicts other options to `Unloaded`, then wakes the selected model. The `mode_switching` 503 `error.message` includes the target, current phase, elapsed time, and ETA when a benchmark is available; the same fields are in `error.details` (`mode`, `switching_to`, `target_model`, `phase`, `since`, `elapsed_seconds`, `phase_elapsed_seconds`, optional `eta_seconds`, and optional `benchmark`).
- Set `scheduler.mode_state_file` to persist the active selection across restarts; otherwise vramsched reconciles against any already-running adopted pod before falling back to `default`.
- See `deploy/k3s/malunggay-a4500-example.yaml` for a full standalone k3s reference manifest (RBAC, NetworkPolicies, Ingress, `k8s_pod.resources`, `default_params`, and `warmup`).

CLI:

```bash
vramsched mode list
vramsched mode status a4500
vramsched mode set a4500 glimmer
```

## Pi extension (`/a4500` mode toggle)

`integrations/pi/vramsched-mode.ts` is a pi extension that toggles a configured mode from inside pi and registers a
`vramsched_mode` tool for the agent:

```bash
ln -sfn /mnt/dev/projects/vramsched/integrations/pi/vramsched-mode.ts ~/.pi/agent/extensions/vramsched-mode.ts
# /reload in pi, then:
#   /a4500            picker (active option marked)
#   /a4500 status     live mode/model states
#   /a4500 glimmer    switch directly
```

Set `VRAMSCHED_URL` (or `~/.config/vramsched/pi.json` / `VRAMSCHED_PI_CONFIG`) and, if admin auth is enabled,
`VRAMSCHED_ADMIN_TOKEN`. See [`integrations/pi/README.md`](integrations/pi/README.md).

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

Acquiring a lease uses the same per-GPU admission controller to sleep/stop non-pinned LLM engines on the target GPU. Leases automatically expire if the holder misses its renewal TTL. On a `central_only` scheduler, lease requests are scored and forwarded to the best matching node agent, and subsequent get/renew/delete calls route to that owning agent.

CLI wrapper around a shell command (acquires, renews at TTL/3, releases on exit/error):

```bash
vramsched lease --scheduler http://127.0.0.1:8080 \
  --vram 18000 --gpu 0 --ttl 10m --acquire-timeout 5m \
  --holder qlora --priority batch -- python train_qlora.py
```

## CLI

```bash
vramsched serve  --config config.yaml [--log-level info]
vramsched doctor --config config.yaml
vramsched status [--scheduler http://127.0.0.1:8080] [--token TOKEN]
vramsched model  [--scheduler URL] [--token TOKEN] [--level 1|2] <wake|sleep|unload> <model-name>
vramsched mode   [--scheduler URL] [--token TOKEN] list | status <mode> | set <mode> <option>
vramsched lease  --vram 18000 [--gpu 0] [--ttl 10m] [--acquire-timeout 5m]
                 [--holder job] [--priority batch] [--token TOKEN]
                 [--node-selector gpu.vendor=nvidia] -- <command...>
```

`doctor` validates YAML, reports per-GPU VRAM (when available), checks `MemAvailable`, verifies the listen port is free, probes each `vllm_sleep` model's `/health` and `/is_sleeping` (catching missing `--enable-sleep-mode`), probes `pinned` health URLs, checks `process` commands are executable, and warns when `k8s_pod` has no kubeconfig/in-cluster token.

`vramsched model wake|sleep|unload` calls the admin control endpoints (`POST /api/v1/models/{id}/wake|sleep|unload`) and prints the updated model snapshot. Use `VRAMSCHED_ADMIN_TOKEN` or `--token` when admin auth is enabled.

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
- Admin routes (`/status`, `/debug/telemetry`, `/v1/leases*`, `/api/v1/models/*/{wake,sleep,unload}`): require `admin_token_env` when set.
- Cluster routes (`/api/v1/nodes*`): require `cluster.auth_token_env` when set.
- `/healthz` and `/metrics` stay unauthenticated for probes/scrapers.

## Multi-node k3s

The repo ships:

- `deploy/k3s/scheduler-deployment.yaml` — central scheduler Deployment + shared ConfigMap (`central_only: true`)
- `deploy/k3s/node-agent-daemonset.yaml` — per-node telemetry/engine agent DaemonSet with GPU device/sysfs mounts
- `deploy/k3s/service.yaml` — `vramsched` ClusterIP Service (+ headless node-agent Service)
- Multi-stage `Dockerfile` producing `vramsched` and `node-agent`

```bash
# Optional but recommended for placement visibility:
kubectl label node <nvidia-node> gpu.vendor=nvidia vramsched.io/enabled=true
kubectl label node <amd-node>    gpu.vendor=amd    vramsched.io/enabled=true

kubectl apply -f deploy/k3s/
kubectl rollout status deployment/vramsched
kubectl get pods -o wide
vramsched status --scheduler http://<scheduler-url>
```

Each node agent:

1. Detects local telemetry (NVIDIA/AMD/RAM) and its `gpu.vendor` (or `mixed` plus `gpu.nvidia`/`gpu.amd` labels) if not explicitly labeled.
2. Filters the shared model list by each model's `node_selector`.
3. Runs local engines/proxy and sends periodic heartbeats (`POST /api/v1/nodes/heartbeat`) with vendor, aggregate + per-GPU VRAM, `MemAvailable`, model states, queued counts, reserve VRAM totals/by-GPU, and the agent endpoint. State transitions also push a debounced immediate heartbeat.
4. Serves local `/v1/*` requests, `/status`, admin model controls, and `/v1/leases` on its agent port (`:8090`).

Central placement (`internal/scheduler/scorer.go`) hard-filters by `node_selector`, model presence (`RequireModel`), and per-GPU total VRAM, then soft-scores:

- `+100` model already `Active` on that node
- `+50` model `SleepingL1` on that node
- `+20` fits in live free VRAM minus lease reservations without eviction
- `-10` per queued or optimistic in-flight request on that node

Requests for a model not hosted locally are forwarded to the highest-scoring live node agent advertising that model. The central proxy tracks optimistic in-flight counts between heartbeats and retries the next eligible node on dial/connect failure before response headers are written (JSON bodies are rewindable via `GetBody`; multipart bodies attempt only the top node).

## Observability

### Prometheus

`GET /metrics` exposes (rendered by a race-free custom collector):

- `scheduler_model_state{model,state}`
- `scheduler_model_in_flight{model}`
- `scheduler_model_queued{model}`
- `scheduler_swap_duration_seconds{model,action}` (buckets 0.05s–300s)
- `scheduler_evictions_total{model,target}`
- `scheduler_queue_wait_seconds{model,priority}` (buckets 0.05s–300s)
- `scheduler_requests_total{model,priority,status}`
- `scheduler_active_leases`
- `scheduler_lease_reserved_vram_mb`
- `scheduler_vram_total_mb{gpu,vendor}`, `scheduler_vram_used_mb{gpu,vendor}`, `scheduler_vram_free_mb{gpu,vendor}`
- `scheduler_ram_available_mb`

### OpenTelemetry / Langfuse

Configure:

```yaml
observability:
  service_name: vramsched
  otlp_endpoint: https://langfuse.example.com/api/public/otel/v1/traces
  otlp_headers:
    Authorization: "Basic <base64(public_key:secret_key)>"
```

Incoming W3C `traceparent` headers are extracted, a server span is created, and internal spans are emitted on the same trace:

- `scheduler.queue_wait`
- `scheduler.evict`
- `scheduler.wake_model`

Spans carry `langfuse.observation.metadata.*` attributes (model, priority, victim, target, vram_mb). Outgoing requests to inference engines receive propagated trace context.

## Stack integration: Vela, Langfuse AI Gateway, and voice

Recommended routing:

```text
Client / orchestra / Vela
        │  (text + embeddings, traceparent)
        ▼
Langfuse AI Gateway
        │  stream_timeout >= 60s
        │  upstream = http://vramsched.default.svc.cluster.local:8080
        ▼
vramsched (ClusterIP: 80 -> :8080)
        ├── /v1/chat/completions
        ├── /v1/embeddings
        └── /v1/models

Voice pipeline
        │  (direct, zero scheduling delay for pinned Whisper/TTS)
        ├── POST /v1/audio/transcriptions   (multipart, temp-file spooled)
        └── POST /v1/audio/speech
        ▼
vramsched  ──> pinned Whisper / TTS endpoints
```

Concrete setup steps:

1. **Scheduler service**: deploy `deploy/k3s/`; the Service is `vramsched.default.svc.cluster.local:80` (container port `8080`).
2. **Langfuse AI Gateway**:
   - Add an upstream/provider pointing at `http://vramsched.default.svc.cluster.local:80`.
   - Set request/stream timeout to at least `60s` (longer for large cold model wakes or process startups).
   - Ensure `stream: true` SSE responses are passed through unbuffered.
   - Forward the incoming `traceparent` header unchanged to the upstream so Langfuse shows `scheduler.*` spans nested under the same trace.
   - Send OTLP traces from vramsched to `https://<langfuse-host>/api/public/otel/v1/traces` with `Authorization: Basic ...` in `observability.otlp_headers`.
3. **Vela**: point Vela's text/embedding provider base URL at the Langfuse AI Gateway endpoint whose upstream is the scheduler. Include `X-GPU-Priority: interactive` for human turns and `api`/`batch` for background jobs when Vela allows custom headers.
4. **Voice**: point `/v1/audio/transcriptions` and `/v1/audio/speech` **directly** at `http://vramsched.default.svc.cluster.local:80` (bypassing the text gateway so audio multipart/spooling and streaming stay direct). Keep pinned `whisper`/`tts` models configured with `engine: pinned`; they are served immediately and never evicted. Forward `traceparent` from the voice service so audio turns appear in the same Langfuse trace.
5. **GPU leases**: call `vramsched lease --vram <MB> -- python train_qlora.py` from batch jobs or CI runners that can reach the scheduler Service.

## Development

```bash
go test -race ./...
go vet ./...
go build ./...
```

CI (`.github/workflows/ci.yml`) runs `go vet`, `go test -race ./...`, and `go build`, then builds and publishes container images to GHCR on non-PR pushes (`latest`, branch, semver, and `sha-*` tags).

## Layout

```text
cmd/scheduler/          serve, doctor, status, lease, model commands
cmd/node-agent/         node agent (telemetry + local engines + heartbeats)
internal/config/        strict YAML loader/validator
internal/driver/        EngineDriver interface + mock/vllm_sleep/process/pinned/k8s_pod
internal/manager/       per-model FSM, priority queue, coalescing, in-flight refs
internal/proxy/         OpenAI reverse proxy, multipart parser, auth, lease/cluster APIs
internal/scheduler/     per-GPU admission queue, VRAM evictor, idle sweeper, placement scorer
internal/lease/         GPU lease manager with TTL expiry and per-GPU reservations
internal/cluster/       node registry / heartbeat store
internal/telemetry/     per-GPU NVIDIA / AMD / RAM collectors + TTL cache
internal/doctor/        preflight diagnostics
internal/obs/           OpenTelemetry + Prometheus
internal/app/           dependency wiring
deploy/k3s/             scheduler Deployment, node-agent DaemonSet, Services, RBAC
```
