# Pi extension: `vramsched-mode`

Toggle a vramsched mode (for example the A4500 `qwen` / `glimmer` / `off` switch) from inside pi.

Install (symlink into pi's auto-discovered extensions directory):

```bash
ln -sfn /mnt/dev/projects/vramsched/integrations/pi/vramsched-mode.ts \
  ~/.pi/agent/extensions/vramsched-mode.ts
```

Run `/reload` in pi (or restart pi), then:

- `/a4500` — picker (active option and live engine state shown; enter switches, esc cancels)
- `/a4500 status` — active option/model and live state of every option
- `/a4500 list` — list all configured modes
- `/a4500 glimmer` — switch directly (confirms first, then vramsched evicts the other option's model and wakes the selected one)
- `/a4500 off` — unload GPU and pause mode (incoming requests receive fast `503 Retry-After`)
- Tool `vramsched_mode` — lets the agent inspect status, or request a switch (always gated behind interactive `ctx.ui.confirm`; refuses unattended switches).

## Configuration

Environment variables:

- `VRAMSCHED_URL` — scheduler base URL (for example `https://vramsched.lan` when exposed via Ingress). If unset, the
  extension tries `http://127.0.0.1:18082`, then `http://127.0.0.1:8080`, then
  `http://vramsched.inference.svc.cluster.local:8080`.
- `VRAMSCHED_ADMIN_TOKEN` — admin bearer token when vramsched auth is enabled.
- `VRAMSCHED_MODE` — mode name (default `a4500`).
- `VRAMSCHED_PI_CONFIG` — optional JSON file (default `~/.config/vramsched/pi.json`):
  `{"url": "...", "token_env": "ENV_NAME", "token": "...", "mode": "a4500"}`.

If vramsched is in-cluster without an Ingress, open a port-forward:

```bash
kubectl --kubeconfig ~/.kube/malunggay-ai.yaml -n inference port-forward svc/vramsched 18082:8080
```

Switching is a real GPU swap: incoming requests receive fast `503 Retry-After` while the swap runs, the other option's
model is evicted to `Unloaded`, and the target is cold-loaded (seconds to ~2 min). Requests in flight cause a
`409 Conflict`; the switch is refused without disturbing them.
