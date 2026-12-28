# Pi extension: `vramsched-mode`

Toggle a vramsched mode (for example the A4500 `qwen` / `glimmer` / `off` switch) from inside pi.

Install (symlink into pi's auto-discovered extensions directory):

```bash
ln -sfn /mnt/dev/projects/vramsched/integrations/pi/vramsched-mode.ts \
  ~/.pi/agent/extensions/vramsched-mode.ts
```

Run `/reload` in pi (or restart pi), then:

- `/a4500` (and `/xtx`, plus any custom key in `targets`) — picker (active option and live engine state shown; enter switches, esc cancels)
- `/a4500 status` / `/xtx status` — active option/model and live state of every option
- `/a4500 list` / `/xtx list` — list all configured modes on that scheduler
- `/a4500 glimmer` / `/xtx qwen` — switch directly (confirms first, then vramsched evicts the other option's model and wakes the selected one)
- `/a4500 off` / `/xtx off` — unload GPU and pause mode (incoming requests receive fast `503 Retry-After`)
- Tool `vramsched_mode` — lets the agent inspect status, or request a switch (always gated behind interactive `ctx.ui.confirm`; refuses unattended switches).

## Configuration

Environment variables:

- `VRAMSCHED_URL` — default scheduler base URL (for example `https://vramsched-malunggay.lab.bismigel.dev`). If unset, the
  extension tries `http://127.0.0.1:18082`, then `http://127.0.0.1:8080`, then
  `http://vramsched.inference.svc.cluster.local:8080`.
- `VRAMSCHED_ADMIN_TOKEN` — default admin bearer token when vramsched auth is enabled.
- `VRAMSCHED_MODE` — default mode name (default `a4500`).
- `VRAMSCHED_<TARGET>_URL` / `VRAMSCHED_<TARGET>_ADMIN_TOKEN` — per-target overrides (e.g. `VRAMSCHED_XTX_URL`, `VRAMSCHED_XTX_ADMIN_TOKEN`).
- `VRAMSCHED_PI_CONFIG` — optional JSON file (default `~/.config/vramsched/pi.json`, mode `0600`):
  ```json
  {
    "url": "http://127.0.0.1:30882",
    "mode": "a4500",
    "targets": {
      "a4500": { "url": "http://127.0.0.1:30882", "token": "...", "mode": "a4500" },
      "xtx":   { "url": "http://192.168.10.86:8000", "token": "...", "mode": "xtx" }
    }
  }
  ```
  A target token can be stored directly in `targets.<name>.token`, or its environment variable named with
  `targets.<name>.token_env`. Per-target `VRAMSCHED_<TARGET>_ADMIN_TOKEN` env vars take precedence over both.

If vramsched is in-cluster without an Ingress, open a port-forward:

```bash
kubectl --kubeconfig ~/.kube/malunggay-ai.yaml -n inference port-forward svc/vramsched 18082:8080
```

Switching is a real GPU swap: incoming requests receive fast `503 Retry-After` while the swap runs, the other option's
model is evicted to `Unloaded`, and the target is cold-loaded (seconds to ~2 min). Requests in flight cause a
`409 Conflict`; the switch is refused without disturbing them.
