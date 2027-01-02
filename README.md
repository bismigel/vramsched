# vramsched

VRAM-aware, engine-agnostic local LLM scheduler and model-swapping gateway for heterogeneous `k3s` clusters (AMD ROCm + NVIDIA CUDA + CPU nodes). It exposes an OpenAI-compatible HTTP gateway, keeps an explicit finite state machine per model, swaps models in/out of GPU memory with VRAM-aware LRU eviction, serves GPU leases for non-HTTP workloads (QLoRA, image generation, batch jobs), and routes multi-node requests through heartbeating node agents.

## Architecture

```text
Clients / SDKs (OpenAI, Vela, LiteLLM)
        │  /v1/*  (Bearer API key when auth enabled)
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│ gateway: aliases · switchable modes · auth · SSE keepalive/errors    │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│ per-model FSM  +  per-GPU admission (priority queue, VRAM evictor)   │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│ drivers: mock · vllm_sleep · process · k8s_pod · pinned              │
└──────────────────────────────────────────────────────────────────────┘
        │
        ▼
     GPUs / host RAM

Side panels: GPU leases (/v1/leases) · /ui dashboard · telemetry · /metrics
```

## Quick start (30 seconds)

1. **Install** — download a release binary from [github.com/bismigel/vramsched/releases](https://github.com/bismigel/vramsched/releases), or:
   ```bash
   go install github.com/bismigel/vramsched/cmd/scheduler@latest
   ```
2. **Run the zero-config demo** (two mock models, no GPU needed):
   ```bash
   vramsched serve --demo
   ```
3. **Stream a response**:
   ```bash
   curl -N http://127.0.0.1:8080/v1/chat/completions \
     -H 'Content-Type: application/json' \
     -d '{"model":"demo-small","stream":true,"messages":[{"role":"user","content":"hi"}]}'
   ```
4. **Open the live dashboard** at <http://127.0.0.1:8080/ui>.

Real hardware: `vramsched init` → `vramsched doctor --config config.yaml` → `vramsched serve --config config.yaml`.

Docker one-liner (demo):

```bash
docker run -p 8080:8080 ghcr.io/bismigel/vramsched:latest serve --demo
```

Compose (after `vramsched init` or `cp config.example.yaml config.yaml`):

```bash
docker compose -f deploy/docker-compose.yml up
```

Kubernetes / k3s: apply [`deploy/k3s/`](deploy/k3s/) manifests and see [`docs/k8s-pod.md`](docs/k8s-pod.md).

## Features

- **OpenAI-compatible proxy**: `/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/rerank`, `/v1/models`, `GET /v1/models/{id}`, `/v1/audio/*`
- **Model aliases, upstream rewriting, default params, backend auth, warmup**
- **Switchable modes** with stable aliases, ETA benchmarks, and `off`
- **Zero-buffering SSE** with comment keepalives during cold wakes and SSE error frames after commit
- **Strict per-model FSM** with thundering-herd coalescing and atomic in-flight refs
- **Per-GPU admission, VRAM/RAM-aware LRU eviction, priority queues, and blocker-naming error details**
- **GPU leases** with automatic expiry, renewal, and central-scheduler forwarding
- **Drivers**: `mock`, `vllm_sleep`, `process`, `k8s_pod` (stdlib REST, no `client-go`), `pinned`
- **Telemetry**: NVIDIA/AMD/mixed per-GPU collection, `/proc/meminfo` `MemAvailable`
- **Auth**: optional env-backed inference, admin, and cluster bearer scopes
- **Hot reload** of models/modes/templates via `SIGHUP` or `POST /api/v1/admin/reload`
- **Embedded `/ui` dashboard** (no build step, sessionStorage-only token)
- **Multi-node k3s** node agents, placement scoring, and RBAC for `k8s_pod`
- **Observability**: `traceparent` propagation, OTel/Langfuse spans, Prometheus `/metrics`

## Documentation

| Doc | Contents |
|---|---|
| [`docs/config-reference.md`](docs/config-reference.md) | Full schema, strict YAML, `templates:`, hot reload, FSM, drivers, admission, auth, lease API |
| [`docs/modes.md`](docs/modes.md) | Switchable modes, progress/ETA fields, curl examples, Pi extension |
| [`docs/routes.md`](docs/routes.md) | Static preferred lanes, auto candidates, fallback, and route reload behavior |
| [`docs/k8s-pod.md`](docs/k8s-pod.md) | `k8s_pod` driver, k3s manifests, RBAC/NetworkPolicy/Ingress, malunggay walkthrough |
| [`docs/langfuse-vela.md`](docs/langfuse-vela.md) | Prometheus, OTel/Langfuse, OpenAI/Vela/LiteLLM wiring, SSE/error details |
| [`docs/cli.md`](docs/cli.md) | Every subcommand/flags, transcripts, development and layout |
| [`docs/ui.md`](docs/ui.md) | `/ui` panels, token handling, phone layout, empty/error states |
| [`config.example.yaml`](config.example.yaml) | Complete commented example config |
| [`deploy/docker-compose.yml`](deploy/docker-compose.yml) | Single-node Compose setup |
| [`deploy/k3s/`](deploy/k3s/) | Scheduler, node-agent, services, `malunggay-a4500-example.yaml` |

`vramsched` is built and tested with Go 1.27; runtime dependencies stay stdlib-focused. Run `go test -race ./... && go vet ./... && go build ./...` to verify a checkout.
