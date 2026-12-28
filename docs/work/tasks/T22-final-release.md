---
id: T22
title: Final integration prove + v0.3.0 release
status: draft
depends: T21
delegation: orchestrator
wave: 6
---
## Goal
All waves landed on main; the whole pack proven end-to-end on real hardware; v0.3.0 tagged and released.

## Checklist (orchestrator)
- Merge order: PR #8 (ETA) + #6 (pi) before wave-3/4 tasks that touch modes.go; wave PRs as they pass.
- Full gate on main: build + vet + `go test -race ./...` (gcc-wrapper PATH).
- Live on malunggay-ai: `serve --demo` (curl SSE + /ui browser checks desktop/400px both themes);
  `init` → `doctor` → serve real config; `status --watch` during a mode switch; long-wake SSE keepalive through
  the k8s_pod example (or slow mock); lease-held 503 names the lease; SIGHUP soft reload with an active stream
  + lease; rejected hard reload names conflicts.
- `goreleaser check` / dry-run; owner's go for tag **v0.3.0** → release workflow publishes binaries; verify
  archive download + `vramsched version` output.
- LICENSE: owner's decision (MIT recommended) — add before tagging if approved.
- Lessons: `orchestra-worker lessons <id>` per landed task → docs/work/lessons.md.
- Floorplan: restore code map (architecture.code.json) + refresh --from-code after landings.
