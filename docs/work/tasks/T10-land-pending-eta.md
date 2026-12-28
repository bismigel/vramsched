---
id: T10
title: Land pending mode-switch ETA + OpenWebUI work
status: done
depends: none
delegation: orchestrator
wave: 0
---
## Goal
The previous session's uncommitted work (mode-switch progress/ETA + wake benchmarks; OpenWebUI integration)
is reviewed, race-tested and landed as its own PR before v3 builds on the same files.

## Record
- Reviewed full diff (FSM benchmark rings under mutex, phase timestamps with op-identity guard, lock order
  modeMu→model.mu verified safe against the idle sweeper; writeAPIErrorDetails; OpenWebUI pipe/filter/installer
  with env/Valves tokens only).
- Rebased cleanly onto origin/main (incl. PR #7 auto-wake retry); `go build` + `go vet` + `go test -race ./...`
  pass (2026-12-28, malunggay-ai).
- Commits a041f91 (modes ETA) + d58985f (openwebui + .gitignore) on `feat/mode-switch-eta` → **PR #8**.
- Merge is the owner's call (asked at the wave-1 checkpoint); v3 specs treat ETA fields as optional until merged.
