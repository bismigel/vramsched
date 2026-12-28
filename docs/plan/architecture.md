# Architecture: vramsched v3 additions

## Stack (decided)
| Area | Choice | Decision |
|---|---|---|
| Language | Go 1.27, stdlib-only runtime (yaml.v3, prometheus, otel already in) | D13–D21 |
| UI | Single-file vanilla HTML/CSS/JS in embed.FS, no build step, no CDN | D16 |
| Terminal watch | ANSI redraw, no TUI library | D17 |
| Release | GoReleaser (CI-side only), CGO_ENABLED=0, linux/darwin × amd64/arm64 | D15 |
| Config growth | `templates:` resolved at Parse; reload = validated plan + atomic apply | D18, D19 |
| Streaming | SSE comment keepalives pre-upstream; post-commit errors as SSE frames | D20 |

## Components and data flow (new/changed parts)

```
vramsched serve --demo ─► config.DemoConfig() (in-memory, gpu:none) ─► app.Build ─► proxy(/status demo:true)
vramsched init ─► telemetry.NewCollector(auto) ─► config.GenerateYAML(probe) ─► ./config.yaml (template skeleton)
vramsched version ─► ldflags main.version/commit

browser ─► GET /ui (embed.FS, public static) ─► polls /status,/debug/telemetry,/api/v1/modes,/v1/leases (admin)
                                        └─► POST mode switch / model wake|sleep|unload / lease delete (admin)
status --watch ─► same four GETs, 1s, ANSI redraw

config.Parse ─► resolve templates (merge, model wins) ─► validate ─► resolved []ModelConfig (runtime unchanged)

SIGHUP / POST /api/v1/admin/reload
  ─► config.Load(startup path) ─► config.Diff(old,new) (internal/config/diff.go)
  ─► plan: immutable-section check → per-model hard/soft classification → add/remove/mode checks
  ─► pre-build new drivers ─► atomic apply (manager lock + atomic.Pointer map swap) ─► 200 summary | 409 conflicts

stream:true + model resting ─► commit 200 SSE ─► `: waking` every 5s ─► Acquire goroutine
  ├─ ok ─► manual upstream body copy w/ flush (non-200 → SSE error frame)
  └─ err ─► data: {"error":{…,details}} + [DONE]
fast failures (mode gate/429/404) ─► unchanged JSON + HTTP status (pre-commit)

Evictor fail-fast ─► typed CapacityError{gpu, required, free, blockers[lease|model|external]}
  ─► proxy writeAcquireError / lease create ─► 503 details naming blockers
```

## Data model
- No persistent state added. New in-memory only: `Config.Templates` (resolved away at Parse), `Config.Demo` (yaml:"-"),
  FSM wake/warmup benchmark rings (already in PR #8), reload plan structs, SSE keepalive ticker per request.
- UI token: sessionStorage (browser, per-tab, never disk). mode_state_file semantics unchanged across reload (D19).
- Ownership: config package owns schema+merge+diff+generate; proxy owns routes/SSE/UI serving; manager owns FSM;
  scheduler owns admission/blocker types; app owns reload apply wiring; cmd owns CLI surface.

## Hard rules (each testable)
1. **Never kill in-flight work on reload**: a model with in_flight>0 or queued>0 is never removed/hard-changed;
   reload either applies atomically or rejects with 409 naming every conflict. *Test: reload during an active SSE
   stream + held lease → stream completes, lease intact, 409 or soft-only apply.*
2. **Secrets stay env-named**: no token literals in YAML/UI/code; UI token only in sessionStorage, never localStorage
   or URLs; `/ui` HTML contains no data. *Test: grep UI bundle for token persistence; config validation rejects literals (existing).*
3. **Strict config stays strict**: templates unknown-field rejected; unknown template ref rejected; no nesting;
   existing configs parse unchanged. *Test: config_test cases + TestLoadExampleConfig.*
4. **SSE frames are spec-legal**: comments start `:`; post-commit errors are `data:` JSON + `[DONE]`; pre-commit fast
   failures keep HTTP status codes. *Test: proxy tests asserting exact frame bytes + 503/429/404 JSON paths.*
5. **Demo needs no hardware**: `serve --demo` boots and streams with gpu:none on a GPU-less host. *Test: run --demo, curl stream.*
6. **init never clobbers**: existing output file without --force → exit 1, file untouched. *Test: init twice.*
7. **UI control actions are admin-scoped**: with admin_token_env set, every POST from the UI requires Bearer;
   401 → token prompt, no retry storm. *Test: Go route test + orchestrator browser check.*
8. **Error payloads stay OpenAI-shaped**: `{error:{message,type,code,param[,details]}}`; existing codes unchanged. *Test: proxy tests.*
9. **No new runtime deps**: go.mod unchanged except none; no client-go, no Node. *Test: git diff go.mod empty.*
10. **Race-free**: `go test -race ./...` passes with the gcc-wrapper PATH (BOARD.md note). *Proof on every landing.*

## Integrations
- GitHub Releases via GoReleaser action (GITHUB_TOKEN, contents:write on tags only); failure = no release, CI stays green.
- Kubernetes: unchanged (k8s_pod driver); reload never touches cluster section (D19).
- Reverse proxies (Traefik/Nginx): SSE keepalive comments + X-Accel-Buffering:no; documented in docs/config-reference.md.
- OpenAI SDKs/Vela/LiteLLM: post-commit SSE error frames documented in docs/langfuse-vela.md (SDKs surface them as stream errors).

## CLI transcripts (Design artifacts for non-screen surfaces)

```
$ vramsched version
vramsched v0.3.0 (a1b2c3d) go1.27.4

$ vramsched serve --demo
vramsched demo mode: 2 mock models (demo-small, demo-large), mode "demo" (alias local-demo)
  UI:      http://127.0.0.1:8080/ui
  Status:  http://127.0.0.1:8080/status
  Try:     curl -N http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' \
             -d '{"model":"demo-small","stream":true,"messages":[{"role":"user","content":"hi"}]}'
{"level":"INFO","msg":"listening","addr":":8080"}

$ vramsched init
Detected 2 GPU(s):
  [0] NVIDIA RTX A4500  20480 MB total → mock-gpu0 budget 19968 MB
  [1] GTX 1660 SUPER    6144 MB total → mock-gpu1 budget 5632 MB
  Host RAM: MemAvailable 42000 MB / 64000 MB
Wrote config.yaml (2 mock models, commented engine examples). Next: vramsched doctor --config config.yaml

$ vramsched init            # second run
vramsched: config.yaml already exists; use --force to overwrite   (exit 1)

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

## Wireframe
- `docs/plan/wireframes/ui.html` — the /ui dashboard (numbered elements, empty/error states, phone width, both themes).
