# CLI reference

Every `vramsched` subcommand, flag, and sample transcript. Back to [`README.md`](../README.md) · related: [`config-reference.md`](config-reference.md), [`modes.md`](modes.md), [`k8s-pod.md`](k8s-pod.md).

```bash
vramsched version
vramsched init   [-o config.yaml] [--force]
vramsched serve  --config config.yaml [--log-level info]
vramsched serve  --demo [--log-level info]
vramsched doctor --config config.yaml
vramsched status [--scheduler http://127.0.0.1:8080] [--token TOKEN]
                 [--timeout 10s] [--watch] [--interval 1s]
vramsched model  [--scheduler URL] [--token TOKEN] [--level 1|2] <wake|sleep|unload> <model-name>
vramsched mode   [--scheduler URL] [--token TOKEN] list | status <mode> | set <mode> <option>
vramsched lease  --vram 18000 [--gpu 0] [--ttl 10m] [--acquire-timeout 5m]
                 [--holder job] [--priority batch] [--token TOKEN]
                 [--node-selector key=val,key=val] -- <command...>
```

`status`, `model`, `mode`, and `lease` accept `--scheduler` (default `$VRAMSCHED_URL` or `http://127.0.0.1:8080`) and `--token` (default `$VRAMSCHED_ADMIN_TOKEN`). Use `--token` / `VRAMSCHED_ADMIN_TOKEN` when admin auth is enabled.

## `version`

Prints the build version, commit, and Go runtime version. Top-level `--version` / `-v` print the same and exit 0.

```text
$ vramsched version
vramsched v0.3.0 (a1b2c3d) go1.27.4
```

## `serve`

Flags:

- `--config PATH` — YAML configuration path (default `config.example.yaml`)
- `--demo` — run the built-in two-model demo (`demo-small`, `demo-large`, mode `demo` alias `local-demo`) with `gpu: none`, no config file and no hardware needed. `--demo` and `--config` are mutually exclusive (exit 2).
- `--log-level LEVEL` — `debug`, `info`, `warn`, or `error` (default `info`)

`SIGHUP` reloads the startup config path (see [`config-reference.md`](config-reference.md#hot-reload)); `SIGINT`/`SIGTERM` shut down cleanly.

```text
$ vramsched serve --demo
vramsched demo mode: 2 mock models (demo-small, demo-large), mode "demo" (alias local-demo)
  UI:      http://127.0.0.1:8080/ui
  Status:  http://127.0.0.1:8080/status
  Try:     curl -N http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' \
             -d '{"model":"demo-small","stream":true,"messages":[{"role":"user","content":"hi"}]}'
{"level":"INFO","msg":"listening","addr":":8080"}
```

## `init`

Probes local GPUs/RAM and writes a validated `config.yaml` skeleton with mock models sized to detected GPU VRAM budgets, plus commented `vllm_sleep`/`process`/`k8s_pod` examples and a commented `modes` example. For a GPU-less host it writes `telemetry.gpu: none` and one `local-mock` model. Never overwrites an existing file without `--force` (exits 1, file untouched).

Flags: `-o`/`--output PATH` (default `config.yaml`), `--force`.

```text
$ vramsched init
Detected 2 GPU(s):
  [0] NVIDIA RTX A4500  20480 MB total → mock-gpu0 budget 19968 MB
  [1] GTX 1660 SUPER    6144 MB total → mock-gpu1 budget 5632 MB
  Host RAM: MemAvailable 42000 MB / 64000 MB
Wrote config.yaml (2 mock models, commented engine examples). Next: vramsched doctor --config config.yaml
```

```text
$ vramsched init            # second run
vramsched: config.yaml already exists; use --force to overwrite   (exit 1)
```

## `doctor`

Validates YAML, reports per-GPU VRAM (when available), checks `MemAvailable`, verifies the listen port is free, probes each `vllm_sleep` model's `/health` and `/is_sleeping` (catching missing `--enable-sleep-mode`), probes `pinned` health URLs, checks `process` commands are executable, and warns when `k8s_pod` has no kubeconfig/in-cluster token.

Flag: `--config PATH` (default `config.example.yaml`). Exits 1 when any check fails.

For Open WebUI reachability, remember that `localhost` inside a container refers to the container itself, not the host. Prefer a shared Docker network DNS name, or `host.docker.internal` with Linux `--add-host=host.docker.internal:host-gateway` (Compose `extra_hosts`) when appropriate, and use a reachable, allowed listener. For example, `docker exec open-webui getent hosts host.docker.internal` can check name resolution, but depends on the image and installed tools.

## `status`

Fetches `GET /status` and pretty-prints JSON. Flags:

- `--scheduler URL`, `--token TOKEN`, `--timeout DURATION` (default 10s)
- `--watch` — poll `/status`, `/debug/telemetry`, `/api/v1/modes`, `/v1/leases` continuously and redraw
- `--interval DURATION` — poll interval for `--watch` (default `1s`, minimum `100ms`; smaller exits 2)

`--watch` renders per-GPU bars, RAM `MemAvailable` bar, model table, modes line (with switching phase/elapsed/ETA when present), and leases; on a TTY it clears/redraws with ANSI codes and colors, non-TTY prints plain sequential blocks; `NO_COLOR` disables color. Partial failures keep the surviving panels and print one error line; 401 prints `admin token required (--token / VRAMSCHED_ADMIN_TOKEN)`. Ctrl-C exits 0 with a clean newline.

```text
$ vramsched status --watch --interval 1s
vramsched http://127.0.0.1:8080            12:03:44        [demo]
GPU 0 RTX A4500   ████████████░░░░░░░░  12288/20480 MB   leases 4096 MB
GPU 1 1660 SUPER  ██░░░░░░░░░░░░░░░░░░   1024/6144 MB
RAM             █████████░░░░░░░░░░░  22000/64000 MB available
MODEL                 STATE      GPU  VRAM   INFLIGHT QUEUED TRANSITION
demo-small            Active     0    2048   1        0      -
demo-large            Starting   0    6144   0        2      wake/starting 4.2s
MODE demo → small (local-demo)   switching→large phase=starting eta=1s
LEASES lease-abc gpu0 4096MB expires 12:08:44
```

## `model`

Calls the admin control endpoints (`POST /api/v1/models/{id}/wake|sleep|unload`) and prints the updated model snapshot.

Flags: `--scheduler URL`, `--token TOKEN`, `--level 1|2` (sleep level, default `1`; anything else exits 2).

```bash
vramsched model wake qwen2.5-7b-instruct
vramsched model sleep qwen2.5-7b-instruct --level 2
vramsched model unload qwen2.5-7b-instruct
```

## `mode`

Lists modes, shows one mode's status/progress, or switches a mode.

Flags: `--scheduler URL`, `--token TOKEN`.

```bash
vramsched mode list
vramsched mode status a4500
vramsched mode set a4500 glimmer
```

`mode list` and `mode status <mode>` call `GET /api/v1/modes[/{name}]`; `mode set <mode> <option|off>` POSTs `{"option":"<option>"}`. Output is pretty-printed JSON. See [`modes.md`](modes.md) for the response fields and mode semantics.

## `lease`

Wraps a shell command with a GPU lease: acquires, renews at TTL/3, and deletes the lease on exit/error. Prints acquisition info on stderr and runs the command with inherited stdio. Returns the wrapped command's exit code. Without `-- <command...>` it holds the lease until SIGINT/SIGTERM.

Flags:

- `--vram MB` (required, > 0)
- `--gpu TARGET` — index, comma indices, UUID, `name:SUBSTR`, or `auto`
- `--ttl DURATION` (default `5m`)
- `--acquire-timeout DURATION` (default `5m`)
- `--holder NAME` — defaults to the wrapped command name or `cli`
- `--priority interactive|api|batch` (default `batch`)
- `--node-selector key=val,key=val` — for central schedulers forwarding to node agents
- `--scheduler URL`, `--token TOKEN`

```bash
vramsched lease --scheduler http://127.0.0.1:8080 \
  --vram 18000 --gpu 0 --ttl 10m --acquire-timeout 5m \
  --holder qlora --priority batch -- python train_qlora.py
```

The underlying HTTP API is documented in [`config-reference.md`](config-reference.md#gpu-lease-api).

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
