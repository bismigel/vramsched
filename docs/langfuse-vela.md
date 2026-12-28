# Observability, tracing, and client wiring (OpenAI, Vela, LiteLLM)

Prometheus metrics, OpenTelemetry/Langfuse setup, OpenAI/Vela/LiteLLM client wiring, voice routing, and SSE semantics for SDK clients. Back to [`README.md`](../README.md) · related: [`config-reference.md`](config-reference.md), [`cli.md`](cli.md).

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

## OpenAI / Vela / LiteLLM client wiring

The gateway is OpenAI-compatible, so point SDK base URLs at the scheduler (or at the Langfuse AI Gateway in front of it) and use a model name, alias, or mode alias as the `model` field.

OpenAI Python SDK:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://vramsched.default.svc.cluster.local:80/v1",
    api_key="not-needed-unless-auth-is-enabled",  # or your VRAMSCHED_API_KEYS value
    timeout=300,  # allow for cold k8s_pod / process starts
)

resp = client.chat.completions.create(
    model="local-a4500",  # or a model id/alias; mode alias resolves to the active option
    messages=[{"role": "user", "content": "hi"}],
)
for chunk in client.chat.completions.create(
    model="local-a4500",
    messages=[{"role": "user", "content": "hi"}],
    stream=True,
):
    if chunk.choices:
        print(chunk.choices[0].delta.content or "", end="")
```

LiteLLM proxy config (`config.yaml`):

```yaml
model_list:
  - model_name: local-a4500
    litellm_params:
      model: openai/local-a4500          # rewritten to the active mode option upstream
      api_base: http://vramsched.inference.svc.cluster.local:8080/v1
      api_key: os.environ/VRAMSCHED_API_KEY   # only needed when api_keys_env is set
      timeout: 300
      stream_timeout: 300
```

Notes for LiteLLM/Vela:

- Keep sampling/thinking overrides in vramsched `models[].default_params` instead of per-client overrides so all callers targeting a model get consistent defaults; caller fields still win over `default_params`.
- Use the mode alias (for example `local-a4500`) so clients do not need updating when the operator switches options. Direct requests to an inactive mode option return `409 Conflict`.
- Send `X-GPU-Priority: interactive|api|batch` on requests when your client/gateway allows custom headers (defaults to `api`).
- Forward `traceparent` unchanged from the client through the AI gateway to vramsched for nested Langfuse traces.

## SSE behavior and post-commit errors (SDK clients)

When `stream: true` targets a local JSON inference route (`/v1/chat/completions`, `/v1/completions`, `/v1/responses`) whose model is not already `Active`, vramsched commits `200 text/event-stream` immediately (with `Cache-Control: no-cache`, `X-Accel-Buffering: no`) and flushes the comment frame `: waking model...\n\n` immediately and every `server.sse_keepalive_interval` (default 5s) while the model wakes.

- Comment frames start with `:` and are legal SSE keepalives; SDKs that skip SSE comments see no content from them, while Traefik/Nginx/proxies keep the connection open through long cold starts.
- `server.sse_keepalive_interval: 0s` disables keepalives and restores legacy blocking behavior.
- Client disconnect during the wake cancels the wake (orphan-abort rules apply).
- **Fast failures before commit keep normal HTTP JSON semantics** (mode gates 503/409, unknown model 404, body-limit 413): clients get the HTTP status plus OpenAI JSON error.
- **Everything that happens after the 200 SSE commit is an SSE error frame**, including queue-full (429 in non-stream form) and admission/capacity failures. The frame shape is:
  ```
  data: {"error":{"message":"...","type":"...","code":"...","param":null,"details":{...}}}

  data: [DONE]

  ```
  SDKs surface this as a stream error carrying the same `message`/`type`/`code`/`details`; `details` is omitted when empty. For a post-commit queue-full frame, `details.retry_after_seconds: 5` carries the retry hint because headers can no longer change. Upstream non-200 responses on a committed stream are also converted to an SSE error frame plus `data: [DONE]`.
- Remote-node forwarded streams keep the normal proxy path; the remote node agent applies its own keepalive and the comments flow through.

### Blocker-naming error details

Errors stay OpenAI-shaped `{error:{message,type,code,param[,details]}}` with the existing codes unchanged; `details` is additive and names the blocker. Examples:

Insufficient capacity (HTTP 503 non-stream, or post-commit SSE error frame for a stream):

```json
{
  "error": {
    "message": "GPU 0: need 8192 MB, 1234 MB free; blocked by lease lease-abc (holder qlora, 4096 MB)",
    "type": "service_unavailable",
    "code": "insufficient_capacity",
    "param": null,
    "details": {
      "model": "qwen2.5-7b-instruct",
      "gpu": "0",
      "required_mb": 8192,
      "free_mb": 1234,
      "blockers": [
        {"kind": "lease", "id": "lease-abc", "owner": "qlora", "vram_mb": 4096, "state": "held"},
        {"kind": "model", "id": "whisper", "vram_mb": 4096, "state": "Active"},
        {"kind": "external", "vram_mb": 2048, "state": "used"}
      ]
    }
  }
}
```

`error.message` names the top blocker. Blocker `kind` is `lease`, `model`, or `external`; empty fields are omitted. Lease-create capacity failures use the same `insufficient_capacity` details shape with `lease_request` in place of `model`. Other additive details:

- `409 mode_inactive_model` — `details: {mode, requested_model, active_option, active_model}`
- `503 mode_off` — `details: {mode}`
- `503 mode_switching` — `details: {mode, switching_to, target_model, phase, since, elapsed_seconds, phase_elapsed_seconds[, eta_seconds][, benchmark]}`
- `429 rate_limit_exceeded` — `details: {model, max_queue_depth}` plus `Retry-After: 5` (SSE frame carries `details.retry_after_seconds: 5` instead of the header)
- `409 reload_*` — `details.conflicts: [{subject, field, reason, state}]` (see [`config-reference.md`](config-reference.md#hot-reload))
