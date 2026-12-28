---
id: T24
title: Filter inactive mode options from /v1/models
status: ready
depends: none
delegation: worker
wave: 8
---
## Goal
Open WebUI and other clients can opt into seeing only stable mode aliases and active mode options in `GET /v1/models`, instead of canonical model IDs that would return 409.

## Decisions
- D28. Read `docs/plan/decisions.md` row D28.
- Config: add `ServerConfig.HideInactiveModeModels bool` with YAML key `hide_inactive_mode_models`. It is optional, defaults to false, and remains subject to `KnownFields(true)` strict decoding.
- Proxy: add `Options.HideInactiveModeModels bool` and the matching `Proxy` field. `app.Build` wires it from `cfg.Server.HideInactiveModeModels`; no other app.go changes.
- When false, `GET /v1/models` behavior is unchanged.
- When true:
  1. Build the set of canonical model IDs that are inactive options of at least one mode. A model is active if it is the active model of ANY mode whose active option is not `off`. If it is active in any mode, it is not hidden. Models not referenced as options in any mode are never hidden.
  2. Skip canonical snapshot entries and registry entries whose IDs are in that hidden set.
  3. Skip model-alias entries whose canonical target is hidden. Keep aliases to visible models.
  4. Keep every stable mode-alias object. In public mode objects (`modeObject`, used by `/v1/models` and `/v1/models/{id}`), when the flag is true, replace `options` with only the active option mapping when the active option is not `off` and exists; otherwise use an empty map. Replace `model_states` with only the active model's state when present; otherwise use an empty map. Preserve `active_option`, `active_model`, and all other fields.
  5. Admin `/api/v1/modes` continues to use `buildModeStatus` and remains complete. Direct canonical/alias `GET /v1/models/{id}` behavior is unchanged; this task filters the list and trims public mode objects only.
- Do not change inference resolution, mode switching, or 409 behavior.

## Owns
- `internal/config/config.go`
- `internal/config/config_test.go`
- `internal/proxy/proxy.go`
- `internal/proxy/modes.go`
- `internal/proxy/proxy_test.go`
- `internal/app/app.go`
- `config.example.yaml`
- `docs/config-reference.md`
- `docs/modes.md`

## Touches
- `internal/app/app.go`: ONLY the proxy Options wiring for the new flag.
- Do not edit sse.go, reload.go, leases.go, or manager/scheduler code.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/proxy -run 'TestHideInactiveModeModels' -v && go test -race ./internal/config -run 'TestLoadExampleConfig' -v`
- Name new tests with prefix `TestHideInactiveModeModels`. Cover: default false preserves all entries; inactive canonical model and its alias are hidden; active canonical model stays; stable mode alias stays and its public options/model_states contain only the active option; off mode has empty options/model_states; a model active in one mode stays visible even if inactive in another; non-mode models stay visible.
- Orchestrator: review the filtering algorithm and verify flag off/on against a daemon with a multi-option mode.

## Out of scope
- Direct GET filtering, admin mode API changes, inference error changes, and DRA (T25).
