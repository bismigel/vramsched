# Open WebUI integration (`/a4500` and `/xtx`)

Switch and inspect vramsched modes from any Open WebUI chat:

- `/a4500 status` or `/a4500` — current option/model/state
- `/a4500 qwen` / `/a4500 glimmer` / `/a4500 off` — switch the A4500 mode
- `/xtx status` / `/xtx` — current XTX option/model/state
- `/xtx qwen` / `/xtx glimmer` / `/xtx off` — switch the XTX mode

The slash-menu entries `/a4500` and `/xtx` are Open WebUI Workspace Prompts with
a selectable option form. Typing the commands directly also works.

## Files

- `vramsched_cmd.py` — Open WebUI **Pipe** (`vramsched_cmd`) that calls the
  vramsched admin API and renders the result as a chat reply. It reads the
  vramsched URLs/tokens from its Valves (falling back to
  `VRAMSCHED_A4500_URL`/`VRAMSCHED_A4500_ADMIN_TOKEN` and
  `VRAMSCHED_XTX_URL`/`VRAMSCHED_XTX_ADMIN_TOKEN`).
- `vramsched_commands_filter.py` — global **Filter**
  (`vramsched_commands_filter`) that detects `/a4500` or `/xtx` in the last
  user message and redirects that turn to `vramsched_cmd`, so no LLM call is
  made for the command.
- `install.py` — installs/updates both functions, sets their valves, enables
  them (the filter globally), and creates the `/a4500` and `/xtx` prompts.

## Install

Requires an Open WebUI admin API key (`ENABLE_API_KEYS=True`) and admin tokens
for both vramsched instances:

```bash
OPENWEBUI_URL=https://chat.lab.bismigel.dev \
OPENWEBUI_API_KEY=sk-... \
VRAMSCHED_A4500_URL=http://vramsched.inference.svc.cluster.local:8080 \
VRAMSCHED_A4500_ADMIN_TOKEN=... \
VRAMSCHED_XTX_URL=http://192.168.10.86:8000 \
VRAMSCHED_XTX_ADMIN_TOKEN=... \
python3 install.py
```

The A4500 URL must be reachable from the Open WebUI pod. In the Bakuran cluster
that is the `inference` namespace Service; the XTX instance is reachable at
`192.168.10.86:8000`.

Open WebUI stores functions and prompts in its database (`/app/backend/data/webui.db`),
so they persist with the existing `open-webui-data` PVC. Run `install.py` again
if that volume is recreated or after editing the plugin files here.
