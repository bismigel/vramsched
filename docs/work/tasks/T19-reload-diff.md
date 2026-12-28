---
id: T19
title: Reload diff library — atomic plan or named conflicts
status: done
depends: T11
delegation: worker
wave: 3
---
## Goal
A pure library that semantically diffs an old and a new `*config.Config` (templates already resolved) and
returns either an atomic apply-plan or a complete list of named conflicts — the judgment half of hot reload,
with zero runtime side effects. T20 wires it into the app.

## Decisions
- D19. Read `docs/plan/decisions.md` row D19 in full — every rule below comes from it.
- New `internal/config/diff.go`:
  ```go
  type Conflict struct { Subject string /* model id | mode name | section */; Field string; Reason string; State string }
  type ModelChange struct { ID string; Kind string /* add|remove|soft|hard */; Old, New *ModelConfig }
  type ModeChange struct { Name string; Kind string /* add|remove|update */; Old, New *ModeConfig }
  type Plan struct { Added, Removed, Updated []ModelChange; Modes []ModeChange; Unchanged int }
  func Diff(old, new *Config, live func(modelID string) (state string, inFlight int64, queued int, ok bool),
      activeOption func(mode string) string, switching func(mode string) bool) (*Plan, []Conflict)
  ```
  `live`/`activeOption`/`switching` are injected by T23 from manager snapshots and proxy mode state; Diff itself
  never touches runtime.
- Rules (evaluate ALL, collect every conflict — never stop at the first):
  1. Sections `server`, `observability`, `telemetry`, `scheduler`, `cluster`: semantic equality via
     `reflect.DeepEqual` on the structs (durations compare as values). Any difference → Conflict{Subject: section,
     Reason: "requires restart"}. (Config.Demo excluded — yaml:"-" and both sides come from files.)
  2. Per-model **hard** fields: Engine, Endpoint, Command, Env, GPU, VramMB, HostRAMMB, Pinned, NodeSelector,
     HealthPath, StartupTimeout, ShutdownTimeout, Mock, K8sPod (DeepEqual per field; maps order-insensitive,
     command/args order-sensitive; `args` exists only inside K8sPod — there is no top-level Args field),
     **ReloadOnUnknownSleep** (D26.1). Changed hard field requires live state Unloaded AND inFlight==0
     AND queued==0, else Conflict{Subject: model, Field, Reason: "hard change requires Unloaded", State}.
  3. **Soft** fields (Aliases, UpstreamModel, DefaultParams, IdleTTL, SleepL2TTL, Warmup, APIKeyEnv):
     always allowed → ModelChange{Kind:"soft"} (or "hard" when hard fields changed legally).
  4. Removal: live state must be Unloaded, inFlight==0, queued==0, AND the model must not be referenced by any
     option of the NEW modes map. Violations → Conflict{Subject: model, Field: "state", Reason: "removal requires
     Unloaded", State: live state} and/or Conflict{Subject: model, Field: "modes", Reason: "still referenced by a
     mode option", State: ""} — emit BOTH when both apply (collect every conflict).
     `live(id)` returning ok=false → Conflict{Subject: model, Field: "state", Reason: "model not found in manager"}
     (reject, never assume Unloaded).
  5. Addition: ModelChange{Kind:"add"} (driver build feasibility is T20's pre-flight, not Diff's).
  6. Modes: checks run only for modes present in OLD (new modes skip active-option/switching checks and start at
     default). Any mode with `switching(name)==true` → Conflict{Subject: mode, Field: "switching", Reason: "mode
     switch in flight; retry after it completes"} (D26.5). Active option (from `activeOption(name)`; "" for an
     existing mode is treated as "off") must exist in the NEW options map, else Conflict{Subject: mode,
     Field: "active_option", Reason: "active option removed; switch to off first"}; `off` ALWAYS survives
     option-set changes (D26.6). Mode removal with active ≠ off → same conflict; removal while off → allowed.
     New modes: Kind add. Option/default/keep_warm/auto_wake/alias changes: Kind update.
  7. Identical models count into Unchanged.
- Conflict JSON shape (D26.9): {subject, field, reason, state} — field/state omitempty; section conflicts use
  the section name as subject with empty field; `updated` in the plan covers soft AND hard changes.
- Diff returns `(plan, nil)` only when zero conflicts; otherwise `(nil, conflicts)` — callers must never apply
  a partial plan. Deterministic ordering: conflicts sorted by Subject then Field; changes in config order.
- Templates: Diff compares RESOLVED configs (T11 resolution runs in Parse) and IGNORES the `Templates` map
  itself (it stays populated for introspection): a template-only edit that changes no resolved model is
  Unchanged; one that changes resolved models is a normal model change.
- D26 (implementation contract) governs the surrounding design; Diff stays pure.

## Owns
- `internal/config/diff.go` (new)
- `internal/config/diff_test.go` (new)

## Touches
- none. No config.go edits (types live in diff.go); no app/proxy/cmd.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/config -run 'TestDiff' -v`
- Table-driven tests for EVERY rule above: immutable section change; hard change on Active/in-flight/queued →
  conflict naming model+field+state; hard change on Unloaded → allowed; soft change on Active → allowed;
  removal of referenced model → conflict; removal unreferenced+Unloaded → allowed; add; active-option removal →
  conflict; multiple conflicts collected in one pass; identical configs → empty plan + Unchanged count;
  determinism (same input → same order); mid-switch mode conflict; `off` survives option changes; removal
  while off allowed; ReloadOnUnknownSleep treated as hard; live ok=false rejected; removal emits both conflicts
  when state and mode-reference both block; new modes skip active-option checks; "" active option treated as off.

## Orchestrator checks
- Orchestrator: review rule table against D19 line by line.
## Out of scope
- Applying the plan, HTTP endpoint, SIGHUP, driver pre-build (T20 core / T23 surface).
