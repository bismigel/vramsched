# vramsched — repo rules for agents

VRAM-aware LLM scheduler + OpenAI-compatible gateway. Go 1.27, stdlib-only runtime ethos.

## Build & test (malunggay-ai)
```bash
export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH  # race tests need gcc
go build ./... && go vet ./... && go test -race ./...
```
Live smoke: `go run ./cmd/scheduler serve --demo` (zero-config, 2 mock models) → `curl -N …/v1/chat/completions`
with `stream:true`, `…/status`, `…/ui`. Real hardware: `vramsched init` → `doctor` → `serve --config config.yaml`.

## Hard rules
- **Stdlib-only runtime**: no client-go, no Node build step, no new heavy deps. GoReleaser is CI-side only.
- **Strict config**: unknown YAML fields rejected; every schema addition optional and backward-compatible;
  secrets are env-var NAMES in config, never literals.
- **Never kill in-flight work**: models with in-flight requests or queued waiters are never evicted/reloaded away;
  hot reload applies atomically or rejects with named conflicts.
- **OpenAI error shape**: `{error:{message,type,code,param[,details]}}`; existing codes stay stable.
- **SSE**: comment keepalives while waking; after a 200 SSE commit, errors are `data:` frames + `[DONE]`.
- **UI token**: sessionStorage only, never localStorage/URL/HTML; `/ui` HTML is a public static asset, all
  data/control APIs admin-scoped.
- `go test -race ./...` must pass before any landing; workers never commit/push/merge — the orchestrator lands
  via PR (main protected).

## Where things live
- Task board: `docs/work/BOARD.md` + `docs/work/tasks/` (orchestra). Decisions: `docs/plan/decisions.md` (D1–D24).
- Architecture map: `floorplan/` (not committed; regenerate with the floorplan skill).
- Schema: `internal/config/config.go` · FSM: `internal/manager/fsm.go` · admission: `internal/scheduler/evictor.go`
  · gateway: `internal/proxy/` · drivers: `internal/driver/` · telemetry: `internal/telemetry/`.
- Lessons after landings: `docs/work/lessons.md`.
