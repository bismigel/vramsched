---
id: T16
title: OpenAI error details naming the blocker
status: draft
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
  active_model}`; message `model %q is not the active option of mode %q (active: %q)`. Code stays `inactive_mode_option`
  (verify existing code string; do not rename).
- **503 mode off**: details `{mode}`; message names the mode and that it is off.
- **503 mode_switching**: already detailed by PR #8 — do not touch beyond keeping it working.
- **429 queue full**: details `{model, max_queue_depth}` (max from the manager/options value available at the
  proxy; if not reachable, `{model}` only — do NOT add new manager API for it). `Retry-After: 5` kept.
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
- No scheduler/lease/manager/sse.go changes — T13 provides the typed errors, T15 the details-capable frame writer.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestProxy|TestErrorDetails|TestSSE' -v`
- Tests: held lease → inference 503 details.blockers contains {kind:lease,id,owner}; pinned model blocker;
  external residual; 409 details name mode+active option; mode-off details; 429 details+Retry-After;
  lease-create 503 details; SSE error frame carries details; existing message/type/code strings unchanged
  where tests already assert them.

## Orchestrator checks
- Orchestrator: live check against a real lease on GPU 0 (malunggay-ai) — 503 names the lease.
## Out of scope
- New error codes, UI rendering of details (T18 shows error.message), reload conflicts (T20 uses the same shape).
