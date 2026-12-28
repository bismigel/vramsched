# Lessons — vramsched

<!-- Append after every landed task: `orchestra-worker lessons <id>` drafts lines; keep only rules that change future specs. -->

- 2026-12-28 (T11/T13/T14 run 1, all exit 4): **orchestrator/human checks never belong in a spec's `## Acceptance` bullets.** The report checker rejects `status: done` when any acceptance item is `met: false`, and honest workers mark orchestrator items false. Put them in a separate `## Orchestrator checks` section; Acceptance holds only worker-runnable proofs + test-coverage requirements.
- 2026-12-28 (T14): **proofs must be single-line and sandbox-runnable.** The worker sandbox has no PyYAML, docker or goreleaser; validate YAML with Go (`gopkg.in/yaml.v3` is a direct dep). Multi-line `proof:` backtick blocks are not picked up by spec_proofs. `go run` remaps child exit codes — build a binary when asserting exit codes (T12).
- 2026-12-28 (scout exit 4, both profiles): **a repo `ORCHESTRA_RW_BINDS` override replaces the profile's binds wholesale.** Always repeat `$HOME/.pi/worker-agent:/home/worker/.pi/agent` — without it the sandbox pi has no custom providers ("No models available") and every run dies in seconds.
- 2026-12-28 (board sync 401): **GitHub repos need `ORCHESTRA_FORGE_TOKEN_CMD='gh auth token'` per-repo**; the global default is the Forgejo token.
- 2026-12-28 (land exit 2 ×3): **until the planning pack merges to main, task worktrees lack `.orchestra/config.env`** (worktrees branch from origin/main), so `land` defaults to direct push and main's pre-push hook blocks it. Pass `pr=true` explicitly (or merge the pack PR first).
- 2026-12-28 (T11 assumption): tasks editing `config.example.yaml` must pin the expected model count/order and name the test that asserts it (`TestLoadExampleConfig`), or the worker guesses the position.
- 2026-12-28 (T13 assumption): typed-error tasks must state the `Error()` wording policy — here: preserve the legacy sentinel text; consumers (T16) build blocker-naming messages from the structured fields.
- 2026-12-28 (T14/T12 ordering): `-X main.version` against a symbol a later task adds is a linker no-op — release-config tasks can land before the version-vars task; the first real release waits for both.
