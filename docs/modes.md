# Switchable modes

A mode groups mutually exclusive models (for example Qwen and Glimmer on one 20 GB A4500) under a stable alias that a gateway can keep pointing at. Back to [`README.md`](../README.md) · related: [`config-reference.md`](config-reference.md), [`cli.md`](cli.md), [`k8s-pod.md`](k8s-pod.md).

```yaml
modes:
  a4500:
    alias: local-a4500
    default: qwen
    keep_warm: true
    auto_wake: false
    options:
      qwen: qwen4-35b-a3b
      glimmer: Muse-Glimmer-1.5-30B
```

- Every option must reference an existing **non-pinned** model in the same config; option name `off` is reserved for unloading the GPU, and a model may belong to at most one mode.
- Requests to the mode alias (or mode name) resolve to the active option's model id and rewrite the outgoing `model` field accordingly (plus any `models[].default_params`). Direct requests to an inactive mode option return `409 Conflict` so stray traffic cannot thrash the GPU.
- With `server.hide_inactive_mode_models: true`, `GET /v1/models` omits inactive option models (and their aliases) and public mode objects expose only the active option in `options`/`model_states`, so clients like Open WebUI never see 409-throwing entries. Admin `/api/v1/modes` output and direct `GET /v1/models/{id}` lookups are unchanged.
- `keep_warm` (default `true`) exempts the currently active mode option from `idle_ttl` eviction; `auto_wake` (default `false`) pre-warms the active option on scheduler startup.
- `GET /api/v1/modes` / `GET /api/v1/modes/{name}` report the active option, active model, switching state, and live state of each option's model. While a switch is in flight they also include `switching_target_model`, `switching_phase`, `switching_since`, `switching_elapsed_seconds`, `switching_phase_elapsed_seconds`, and (once the target model has completed at least one wake) `wake_benchmark` / `eta_seconds`. The benchmark is an in-memory rolling average of the last 8 wake and warmup durations per model.
- `POST /api/v1/modes/{name}` with `{"option":"glimmer"}`, `{"model":"Muse-Glimmer-1.5-30B"}`, or `{"option":"off"}` (or `{"off":true}`) gates incoming mode requests with fast `503 Retry-After`, pre-checks in-flight/pinned models (`409 Conflict` without disturbing in-flight work), evicts other options to `Unloaded`, then wakes the selected model. The `mode_switching` 503 `error.message` includes the target, current phase, elapsed time, and ETA when a benchmark is available; the same fields are in `error.details` (`mode`, `switching_to`, `target_model`, `phase`, `since`, `elapsed_seconds`, `phase_elapsed_seconds`, optional `eta_seconds`, and optional `benchmark`).
- Set `scheduler.mode_state_file` to persist the active selection across restarts; otherwise vramsched reconciles against any already-running adopted pod before falling back to `default`.
- See [`deploy/k3s/malunggay-a4500-example.yaml`](../deploy/k3s/malunggay-a4500-example.yaml) for a full standalone k3s reference manifest (RBAC, NetworkPolicies, Ingress, `k8s_pod.resources`, `default_params`, and `warmup`), documented in [`k8s-pod.md`](k8s-pod.md).

## curl examples

```bash
# List all modes (admin route; omit Authorization when auth is disabled)
curl -s http://127.0.0.1:8080/api/v1/modes

# Inspect one mode: active option/model, per-option model states, and
# switching progress/ETA fields while a switch is in flight
curl -s http://127.0.0.1:8080/api/v1/modes/a4500

# Switch to glimmer (evicts qwen, wakes Muse-Glimmer-1.5-30B)
curl -s -X POST http://127.0.0.1:8080/api/v1/modes/a4500 \
  -H 'Content-Type: application/json' \
  -d '{"option":"glimmer"}'

# Switch by model id instead of option name
curl -s -X POST http://127.0.0.1:8080/api/v1/modes/a4500 \
  -H 'Content-Type: application/json' \
  -d '{"model":"Muse-Glimmer-1.5-30B"}'

# Switch off: unload the active model and fail incoming mode requests fast
curl -s -X POST http://127.0.0.1:8080/api/v1/modes/a4500 \
  -H 'Content-Type: application/json' \
  -d '{"option":"off"}'

# Send inference through the stable mode alias
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"local-a4500","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

While a switch is running, `/api/v1/modes/a4500` reports the optional progress fields (for example `switching_phase`, `switching_elapsed_seconds`, `switching_phase_elapsed_seconds`, `eta_seconds`, `wake_benchmark`). `eta_seconds` is only present once a wake benchmark exists for the target model; first-ever switches report phase/elapsed and omit ETA. A request during a switch gets `503 mode_switching` with those progress details in `error.details`.

Reloading config preserves an active option that still exists in the new `options` map, starts new modes at `default` without auto-waking, and rejects a reload with 409 if the mode is mid-switch or its active option disappears (switch to `off` first). See [`config-reference.md`](config-reference.md#hot-reload).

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
`VRAMSCHED_ADMIN_TOKEN`. See [`integrations/pi/README.md`](../integrations/pi/README.md).
