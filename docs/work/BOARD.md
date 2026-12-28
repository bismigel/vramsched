# vramsched Task Board

Environment note for Go race tests on `malunggay-ai`:
```bash
export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH
```

## v2 — Hardening & Feature Pack (all landed)
T01–T09: see git history through PR #7 and `docs/plan/decisions.md` D1–D11. Task files archived in `tasks/`.

## v3 — First-Run Experience & Adoption (decisions D12–D24)

Planning pack: `docs/plan/{brief,scope,architecture,decisions}.md`, wireframe `docs/plan/wireframes/ui.html`,
blueprint `floorplan/` (not committed). Base: `origin/main`; everything lands via PR (main protected).
**Merge gate:** PR #8 (mode ETA) and #6 (pi multi-target) should merge before wave 3+ tasks touch `modes.go`.

### Wave 1 — parallel foundations
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T10 | Land pending mode-ETA + OpenWebUI (PR #8, merged) | orchestrator | none | done | [T10](tasks/T10-land-pending-eta.md) |
| T11 | Config schema: templates + demo/sse fields (PR #34, merged) | worker | none | done | [T11](tasks/T11-config-templates-schema.md) |
| T13 | Typed capacity errors naming blockers (PR #33, merged) | worker | none | done | [T13](tasks/T13-capacity-blocker-errors.md) |
| T14 | GoReleaser + release workflow + compose (PR #35, merged) | worker | none | done | [T14](tasks/T14-release-compose.md) |

### Wave 2
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T12 | First-run CLI: version / --demo / init (PR #38, merged) | worker | T11 | done | [T12](tasks/T12-first-run-cli.md) |
| T15 | SSE keepalive (PR #37, merged) | worker | T11 T13 | done | [T15](tasks/T15-sse-keepalive.md) |

### Wave 3 — parallel
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T16 | OpenAI error details naming blockers (PR #40, merged) | worker | T13 T15 | done | [T16](tasks/T16-error-details.md) |
| T17 | status --watch (PR #41, merged) | worker | T12 | done | [T17](tasks/T17-status-watch.md) |
| T19 | Reload diff library (PR #36, merged) | worker | T11 | done | [T19](tasks/T19-reload-diff.md) |

### Wave 4
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T18 | Embedded /ui dashboard (PR #42, merged; browser-verified) | worker | T15 T16 | done | [T18](tasks/T18-embedded-ui.md) |

### Wave 5
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T20 | Hot reload core (PR #43, merged) | split | T19 T18 | done | [T20](tasks/T20-hot-reload.md) |

### Wave 6
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T23 | Hot reload surface (PR #44, merged) | split | T20 T17 T16 | done | [T23](tasks/T23-reload-surface.md) |

### Wave 7
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T21 | README split + docs/ (PR #45, merged) | worker | T11–T20 T23 | done | [T21](tasks/T21-readme-docs.md) |
| T22 | Final prove + v0.3.0 release | orchestrator | T21 | draft | [T22](tasks/T22-final-release.md) |

### Dependency graph
```text
T11 ─┬─► T12 ─► T17 ──────────────────┐
     ├─► T15 ─┬─► T16 ─┬─► T18 ─► T20 ─┼─► T23 ─► T21 ─► T22
     │        │        │              │
T13 ──────────┘        └──────────────┤
T14 (independent)                     │
T11 ─► T19 ───────────────────────────┘
```

File-ownership chains (why waves serialize): `proxy.go` T15→T16→T18→T23 · `main.go` T12→T17→T23 ·
`app.go` T13→T15→T18→T20→T23 · `modes.go` T16→T23 · `fsm.go` T20 only · `config.go` T11→T24→T25.

## Phase 1–5 follow-up
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T24 | Filter inactive mode options from /v1/models | worker | none | draft | [T24](tasks/T24-filter-inactive-models.md) |
| T25 | k8s_pod DRA resourceClaims support | split | T24 | draft | [T25](tasks/T25-k8s-pod-dra.md) |
