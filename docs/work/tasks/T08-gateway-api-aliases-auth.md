---
id: T08
title: OpenAI API coverage, model aliases/rewriting, multipart cap, auth middleware, failover, and admin controls
status: done
depends: T02 T05 T07
delegation: split
wave: 4
---
## Goal
Complete the HTTP gateway surface in `internal/proxy`: add remaining OpenAI endpoints, model aliases and `upstream_model` rewriting, bounded multipart spooling, env-backed optional Bearer auth, central multi-node lease forwarding, optimistic in-flight tracking + dial-failure failover, `429 Retry-After` queue-full responses, tuned `http.Transport`, and manual model control endpoints (`/wake`, `/sleep`, `/unload`).

## Decisions
Implements proxy/HTTP parts of **D7, D9, D10, D11** (`docs/plan/decisions.md`).

1. **Proxy options (`internal/proxy/proxy.go`):**
   - Extend `Options` (all new fields optional with safe defaults so existing callers compile unchanged):
     - `SafetyMarginMB int64`
     - `MaxJSONBodyBytes int64` (default `32 << 20`)
     - `MaxMultipartBodyBytes int64` (default `256 << 20`)
     - `ModelAliases map[string]string` (`alias -> canonicalModelName`)
     - `ModelUpstream map[string]string` (`canonicalModelName -> upstreamModelName`)
     - `ModelGPU map[string]string` (`canonicalModelName -> gpuSpec`)
     - `ModelPinned map[string]bool` (`canonicalModelName -> pinned`)
     - `CentralOnly bool`
     - `Auth AuthOptions`:
       ```go
       type AuthOptions struct {
           APIKeys      []string // inference routes (/v1/* except /v1/leases)
           AdminToken   string   // /v1/leases*, /api/v1/models/*, /status, /debug/telemetry
           ClusterToken string   // /api/v1/nodes/*
       }
       ```
   - **Tuned HTTP transport:** Replace bare `http.DefaultTransport` with a cloned `http.Transport` setting `MaxIdleConns: 128`, `MaxIdleConnsPerHost: 32`, `IdleConnTimeout: 90 * time.Second`, `ResponseHeaderTimeout: 0` (must remain 0 for slow TTFT / long SSE streams).

2. **Authentication middleware (`internal/proxy/auth.go`, new):**
   - Constant-time token comparison (`crypto/subtle.ConstantTimeCompare`) against `Authorization: Bearer <token>`.
   - Three scopes:
     - `requireInferenceAuth`: no-op if `len(APIKeys) == 0`; otherwise accepts any configured API key OR `AdminToken`.
     - `requireAdminAuth`: no-op if `AdminToken == ""`.
     - `requireClusterAuth`: no-op if `ClusterToken == ""`.
   - `/healthz` and Prometheus `/metrics` remain unauthenticated (for k8s probes and Prometheus scraper).
   - Unauthorized requests return HTTP `401` with OpenAI-shaped error (`type: "authentication_error"`, `code: "invalid_api_key"`).

3. **OpenAI API completeness, aliases & upstream rewriting (`internal/proxy/proxy.go`, `internal/proxy/parser.go`):**
   - Register additional routes:
     - `GET /v1/models/{id}` (returns single OpenAI model object or `404 model_not_found`)
     - `POST /v1/completions`
     - `POST /v1/responses`
     - `POST /v1/rerank`
     - `POST /v1/audio/translations` (multipart, same spooling path as `/v1/audio/transcriptions`)
   - **Alias resolution:** Resolve requested model via `p.modelAliases[requested]` before lookup; `/v1/models` lists canonical models plus any aliases (or includes `"aliases": [...]` on canonical entries AND resolves aliases in `GET /v1/models/{id}` and inference routes).
   - **Upstream model rewriting (`internal/proxy/parser.go`):**
     - Add `RewriteJSONModel(r *http.Request, newModel string) error`: decodes top-level JSON into `map[string]json.RawMessage`, replaces `"model"` with `json.Marshal(newModel)`, re-encodes, and rewinds `r.Body` / `r.ContentLength` / `r.GetBody`. Only invoked when `p.modelUpstream[canonical] != ""` and differs from the incoming model name (zero overhead otherwise).
     - Add `RewriteMultipartModel(r *http.Request, newModel string) (cleanup func(), err error)`: streams existing spooled multipart file into a new temp file replacing only the `"model"` part value (never buffering audio in RAM), rewinds `r.Body`.
   - **Body size caps (`internal/proxy/parser.go`):**
     - `PeekJSONModelWithLimit(r, maxBytes)` (keep `PeekJSONModel` calling it with default `32 MiB`).
     - `PeekMultipartModelWithLimit(r, maxBytes)`: wrap `io.LimitReader(r.Body, maxBytes+1)` when spooling to temp file; if `n > maxBytes`, delete temp file and return sentinel `ErrBodyTooLarge` -> HTTP `413 Request Entity Too Large`.
   - **OpenAI error format & `429` (`internal/proxy/leases.go`, `internal/proxy/proxy.go`):**
     - Update `writeJSONError` to include `"code"` and `"param": nil` (`{"error": {"message": ..., "type": ..., "code": ..., "param": null}}`).
     - Map `manager.ErrQueueFull` -> HTTP `429 Too Many Requests` with header `Retry-After: 5` and `code: "rate_limit_exceeded"`.
     - Map `scheduler.ErrInsufficientVRAM` / `scheduler.ErrInsufficientRAM` -> HTTP `503 Service Unavailable` with `code: "insufficient_capacity"`.
   - **`/v1/models` remote metadata:** Use `p.modelPinned[modelID]` instead of hardcoding `pinned: false` for remote models.

4. **Multi-node routing, optimistic in-flight & failover (`internal/proxy/proxy.go`):**
   - Pass `SafetyMarginMB: p.safetyMarginMB`, `GPU: p.modelGPU[canonical]`, `RequireModel: true`, and `OptimisticInFlight: p.snapshotInFlight()` into `scheduler.ScoreNodes`.
   - Track `remoteInFlight map[string]int` under a mutex: increment before forwarding to `nodeID`, decrement in `defer`.
   - **Dial-failure failover:** When forwarding to a remote node and `scores` has >1 candidate, if the proxy gets a connection/dial error *before* response headers are written (and body can be rewound via `r.GetBody`), retry the next highest-scoring candidate (up to 2 retries). For non-rewindable bodies (multipart), attempt the best candidate directly.

5. **Multi-node lease forwarding (`internal/proxy/leases.go`):**
   - Add a `remoteLeases` map (`leaseID -> remoteLeaseRef{NodeID, Endpoint}`) guarded by `sync.RWMutex`.
   - On `POST /v1/leases`:
     - If `p.centralOnly` OR (len(`req.NodeSelector`) > 0 and local node has no matching GPUs and `p.registry != nil`):
       - Call `scheduler.SelectNode(p.registry.List(), PlacementRequest{NodeSelector: req.NodeSelector, GPU: req.GPU, VRAMRequiredMB: req.VRAMMB, SafetyMarginMB: p.safetyMarginMB, RequireModel: false, MaxHeartbeatAge: p.registry.TTL()})`.
       - If no node matches -> `503 insufficient_capacity`.
       - Forward `POST <node.Endpoint>/v1/leases` (attaching `AdminToken` Bearer header if configured), decode created `lease.Lease`, store `remoteLeases[created.ID] = {NodeID, Endpoint}`, and return `201` with the lease JSON (include optional `"node_id"` or keep `lease.Lease` compatible).
   - On `GET /v1/leases/{id}`, `POST /v1/leases/{id}/renew`, `DELETE /v1/leases/{id}`:
     - If `id` is in `remoteLeases`, proxy the request to that node agent (removing from `remoteLeases` on `DELETE` or `404`).
   - On `GET /v1/leases`: return local leases plus live remote leases (or aggregate active leases tracked in `remoteLeases` / queried from owning nodes cleanly).

6. **Manual model control endpoints (`internal/proxy/proxy.go`):**
   - `POST /api/v1/models/{id}/wake` (admin auth): calls `p.manager.Wake(ctx, id, manager.PriorityInteractive)` (or forwards to owning node in `central_only`).
   - `POST /api/v1/models/{id}/sleep` (admin auth): optional JSON `{"level": 1|2}` (default 1); calls `p.manager.Evict(ctx, id, StateSleepingL1|L2)`.
   - `POST /api/v1/models/{id}/unload` (admin auth): calls `p.manager.Evict(ctx, id, StateUnloaded)`.
   - Return `409 Conflict` if `ErrInFlight` or `ErrBusy`, `400` if `ErrPinned` or `ErrUnsupportedTarget`, `404` if `ErrModelNotFound`, `200` with updated `ModelSnapshot` on success.

## Owns
- `internal/proxy/proxy.go`
- `internal/proxy/parser.go`
- `internal/proxy/leases.go`
- `internal/proxy/auth.go` (new)
- `internal/proxy/proxy_test.go`

## Touches
- None outside `Owns`.

## Acceptance
- proof: `go test -race -count=1 -v ./internal/proxy/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests in `internal/proxy/proxy_test.go` must cover:
  1. New routes: `/v1/completions`, `/v1/responses`, `/v1/rerank`, `/v1/audio/translations`, `GET /v1/models/{id}`.
  2. Alias + `upstream_model` rewrite: request with `"model":"fast-coder"` routes to canonical model and upstream mock receives `"model":"qwen35-4b-upstream"`.
  3. Multipart body exceeding `MaxMultipartBodyBytes` returns `413` and removes temp spool file.
  4. `ErrQueueFull` returns `429` with `Retry-After` header and OpenAI `error.code`.
  5. Auth middleware: rejects missing/wrong token with `401` on inference, admin, and cluster routes when configured, while `/healthz` and `/metrics` remain `200`.
  6. Central-only lease forwarding: `POST /v1/leases` -> forwarded to matching mock node agent, `renew` and `DELETE` route to the same agent.
  7. Remote failover: dead top-scoring node (closed port) fails over to 2nd healthy node and returns `200`.
  8. Admin endpoints: `POST /api/v1/models/{id}/wake` -> `Active`, `/unload` -> `Unloaded`, returns `409` while a request is `inFlight`.

## Out of scope
- Wiring all new `proxy.Options` fields from `config.Config` in `internal/app/app.go` (`T09`).
- Prometheus request counter wiring (`T09`).
