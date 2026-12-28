---
id: T15
title: SSE keepalive while waking
status: ready
depends: T11 T13
delegation: worker
wave: 2
---
## Goal
A `stream:true` request for a sleeping/unloaded model no longer sits silent through a 3-minute k8s_pod wake:
the gateway commits `200 text/event-stream` immediately and sends `: waking model...` comment frames every 5s,
so Traefik/Nginx/OpenAI SDKs keep the connection.

## Decisions
- D20 + **D25** (commit boundary, frame details, lenient stream parse, route allowlist, remote exclusion).
  Read both rows in `docs/plan/decisions.md` — they are the contract; every scout ambiguity is settled there.
- **Where**: `handleModelRequest` in proxy.go, after alias/mode resolution and body rewriting, BEFORE
  `manager.Acquire`. Pre-commit fast failures keep today's JSON+HTTP semantics: mode gates (503/409),
  unknown model 404, body-limit 413. Existing mode-gate tests (modes_test.go) must pass UNCHANGED.
- **Commit condition** (all must hold): route in {/v1/chat/completions, /v1/completions, /v1/responses}
  (all /v1/audio/* excluded); parsed `stream == true`; model is LOCAL (`manager.HasModel`) and routed locally
  (remote forwardRemote path unchanged — D25.2); snapshot state NOT Active (Starting/queued included — D25.7);
  `Options.SSEKeepaliveInterval > 0` (0 → legacy blocking path, byte-identical to today).
- **Commit**: 200 with `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache`,
  `X-Accel-Buffering: no`, `Connection: keep-alive`; flush `: waking model...\n\n` immediately, then every
  interval. Acquire runs in a goroutine with a cancellable ctx derived from r.Context(); select on result /
  ctx.Done / ticker. Disconnect cancels the wake (orphan abort applies). In-flight Release semantics identical
  to the normal path. The committed writer must preserve Flush/Unwrap through the obs status wrapper
  (see internal/obs/otel.go statusResponseWriter pattern).
- **Success**: build the upstream request from the already-rewritten request; `transport.RoundTrip` manually
  (ReverseProxy stays on the normal path). Upstream 200: copy body through the committed writer, flush after
  every read (32KB buf); do NOT forward upstream headers/status. Upstream non-200: read ≤64KB; reuse OpenAI
  error JSON message/type/code when present, else `upstream_error`/`bad_gateway`; emit as SSE error frame.
- **Failure after commit** (ANY Acquire error incl. queue-full and capacity — D25.1): emit
  `data: {"error":{...}}\n\n` + `data: [DONE]\n\n`. Refactor `writeAcquireError` into
  `acquireErrorInfo(ctx context.Context, err error) acquireErrInfo` where
  `acquireErrInfo{Status int; Message, Type, Code string; RetryAfter string; Details map[string]any}` —
  preserves the EXACT existing mapping order (ctx.Err() checks first — D25.3). JSON path uses it unchanged
  (RetryAfter header kept); SSE path uses Message/Type/Code/Details, drops the header, and for queue-full sets
  `Details["retry_after_seconds"]=5` (D25.1). Details nil today — T16 populates; omit `details` from the frame
  when nil or len 0 (D25.6). Frame JSON via the same map shape as writeAPIErrorDetails (encoding/json sorts
  keys — tests parse, never assert key order; exact bytes only for the comment frame and [DONE]).
- **parser.go**: `PeekJSONModel`/`PeekJSONModelWithLimit` return `(model string, stream bool, err error)`.
  Decode `stream` leniently via json.RawMessage (`string(raw)=="true"`); non-bool → false, never a 400
  (D25.4). `ParseJSONModel` signature UNCHANGED. Update all callers incl. proxy_test.go peek call sites.
- **app.go**: wire `Options.SSEKeepaliveInterval` from `cfg.Server.SSEKeepaliveInterval` (T11 field) in Build.
  Nothing else in app.go (Demo flag is T18; reload is T20).
- New `internal/proxy/sse.go`: keepalive writer + committed-request plumbing. proxy.go changes stay minimal.

## Owns
- `internal/proxy/proxy.go`
- `internal/proxy/parser.go`
- `internal/proxy/sse.go` (new)
- `internal/proxy/sse_test.go` (new)
- `internal/proxy/proxy_test.go`
- `internal/app/app.go`

## Touches
- `internal/app/app.go`: ONLY the SSEKeepaliveInterval Options wiring in Build.
- No modes.go/leases.go/scheduler/manager/config edits. modes_test.go must pass unchanged.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestSSE|TestProxy|TestPeek' -v`
- Tests (mock driver WakeDelay ~300ms, interval ~50ms via newProxyHarness Options): ≥1 exact
  `: waking model...\n\n` before first data byte; success streams real chunks + [DONE]; acquire failure →
  200 + parsed error frame (message/type/code) + exact `data: [DONE]\n\n`; queue-full → frame with
  details.retry_after_seconds=5; upstream non-200 → error frame; pre-commit mode-switch 503 / unknown 404
  stay JSON (existing tests unchanged); non-stream unchanged; interval 0 legacy; disconnect mid-wake cancels
  (orphan abort, no goroutine leak); lenient stream parse (`"true"` string → non-stream, no 400);
  audio route with stream:true never commits SSE.

## Orchestrator checks
- Orchestrator: live `serve --demo` + `curl -N` through a slow wake (after T12 lands); frame inspection.
## Out of scope
- /status demo flag + Options.Demo (T18), blocker details population (T16), UI (T18), reload (T20).
