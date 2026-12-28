---
id: T16
title: OpenAI error details naming the blocker
status: ready
depends: T13 T15
delegation: worker
wave: 3
---
## Goal
409 (inactive mode option), 503 (insufficient capacity, mode off), 429 (queue full) and lease-create failures
return OpenAI-shaped errors whose `details` name the blocker: which lease holder owns the GPU, which model is
pinned/in-flight, which mode option is active.

## Decisions
- D21. Read `docs/plan/decisions.md` row D21. T13's `scheduler.CapacityError`/`Blocker` and T15's shared
  `acquireErrorInfo` are on the base — consume them, do not re-implement.
- **insufficient_capacity (inference 503 + lease-create 503)**: `errors.As` → `*scheduler.CapacityError`;
  `error.details` = `{model|lease_request, gpu, required_mb, free_mb, blockers:[{kind,id,owner,vram_mb,state}]}`
  (omit empty fields; blockers sorted desc as T13 provides). `error.message` names the top blocker, e.g.
  `GPU 0: need 8192 MB, 1234 MB free; blocked by lease lease-abc (holder qlora, 4096 MB)`. Existing
  type/code (`service_unavailable`/`insufficient_capacity`) unchanged.
- **409 inactive option** (modes.go `resolveRequestModel`): details `{mode, requested_model, active_option,
  active_model}`; message `model %q is not the active option of mode %q (active: %q)`. The existing code string is
  **`mode_inactive_model`** (verified by scout) — keep it, do not rename.
- **503 mode off**: details `{mode}`; message names the mode and that it is off.
- **503 mode_switching**: already detailed by PR #8 — do not touch beyond keeping it working.
- **429 queue full**: details `{model, max_queue_depth}`. `max_queue_depth` is not currently reachable from the
  proxy: add `Options.MaxQueueDepth int` (proxy.go) and wire it from `cfg.Scheduler.MaxQueueDepth` in app.Build
  (one line, allowed Touch). `Retry-After: 5` kept.
- **SSE path**: T15's `acquireErrorInfo` struct already carries `Details` and the frame writer includes it —
  populate `Details` in the mapping; do NOT edit sse.go.
- All payloads stay `{error:{message,type,code,param[,details]}}` via `writeAPIErrorDetails`.

## Owns
- `internal/proxy/proxy.go`
- `internal/proxy/leases.go`
- `internal/proxy/modes.go`
- `internal/proxy/proxy_test.go`
- `internal/proxy/modes_test.go`

## Touches
- `internal/app/app.go`: ONLY the `MaxQueueDepth: cfg.Scheduler.MaxQueueDepth` line in the proxy.Options construction.
- No scheduler/lease/manager/sse.go changes — T13 provides the typed errors, T15 the details-capable frame writer.
- Preserve every existing error code string (lease-create paths included); details are additive.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestProxy|TestErrorDetails|TestSSE' -v`
- Tests: name new tests `TestErrorDetails*` (the proof regex matches them); held lease → inference 503 details.blockers contains {kind:lease,id,owner}; pinned model blocker;
  external residual; 409 details name mode+active option; mode-off details; 429 details+Retry-After;
  lease-create 503 details; SSE error frame carries details; existing message/type/code strings unchanged
  where tests already assert them.

## Orchestrator checks
- Orchestrator: live check against a real lease on GPU 0 (malunggay-ai) — 503 names the lease.
## Out of scope
- New error codes, UI rendering of details (T18 shows error.message), reload conflicts (T20 uses the same shape).
