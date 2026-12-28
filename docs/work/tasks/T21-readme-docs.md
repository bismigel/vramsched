---
id: T21
title: README split + docs/ deep dives
status: ready
depends: T11 T12 T13 T14 T15 T16 T17 T18 T19 T20 T23
delegation: worker
wave: 7
---
## Goal
A GitHub visitor skims the root README in under a screen (problem → one diagram → 30s quickstart → features)
and finds every deep dive in docs/. No reference content is lost; everything still cross-links.

## Decisions
- D22, D23. Read `docs/plan/decisions.md` rows D22/D23 and `docs/plan/architecture.md` transcripts.
- Root `README.md` ≤ ~130 lines: title + one-paragraph problem; ONE ASCII architecture diagram
  (clients/SDKs → gateway [aliases/modes/auth] → FSM + per-GPU admission → drivers [mock/vllm/process/k8s_pod/pinned]
  → GPUs; side panels: leases, /ui, telemetry, metrics); 30-second quickstart:
  (1) install: release binary link (github.com/bismigel/vramsched/releases) or `go install ./cmd/scheduler@latest`
  — use `go install github.com/bismigel/vramsched/cmd/scheduler@latest`;
  (2) `vramsched serve --demo`; (3) the curl SSE one-liner; (4) open `/ui`;
  alternative: `vramsched init` → `doctor` → `serve --config config.yaml`; docker one-liner
  `docker run -p 8080:8080 ghcr.io/bismigel/vramsched:latest serve --demo` + compose path
  (`docker compose -f deploy/docker-compose.yml up` after init/copy example); feature bullets (short, one line
  each); docs link table; k3s pointer to deploy/k3s + docs/k8s-pod.md.
- Move existing README deep-dive content VERBATIM (edit only links/field additions) into:
  - `docs/config-reference.md`: full configuration section + state machine + every field incl. NEW:
    `templates:` (merge rules from D18), `server.sse_keepalive_interval`, hot reload (D19 semantics: what
    applies live, what 409s, SIGHUP + endpoint examples), strict-YAML rules.
  - `docs/modes.md`: modes section incl. PR #8 progress/ETA fields + curl examples.
  - `docs/k8s-pod.md`: k8s_pod driver + deploy/k3s manifests + RBAC/NetworkPolicy/Ingress notes + the
    malunggay-a4500-example walkthrough.
  - `docs/langfuse-vela.md`: observability/OTel/Langfuse setup + OpenAI/Vela/LiteLLM client wiring + NEW:
    SSE keepalive behavior and post-commit SSE error-frame semantics for SDK clients (D20), blocker-naming
    error.details examples (D21).
  - `docs/cli.md`: every subcommand + flags + transcripts (serve/--demo, init, version, status/--watch,
    doctor, lease, model, mode) — match `docs/plan/architecture.md` transcripts.
  - `docs/ui.md`: /ui panels, token handling (sessionStorage only), phone use, empty/error states, demo badge.
- `config.example.yaml`: add the `sse_keepalive_interval` comment if T11 left it terse; keep templates example.
- Typo check: re-verify line 1 is `# vramsched` (already fixed — the reported "ramsched" typo must not exist
  anywhere; grep the whole repo for `\bramsched\b`).
- All internal links updated (README ↔ docs ↔ config.example.yaml ↔ deploy/). No content deleted without a
  new home. Do not touch Go code.

## Owns
- `README.md`
- `docs/config-reference.md` (new)
- `docs/modes.md` (new)
- `docs/k8s-pod.md` (new)
- `docs/langfuse-vela.md` (new)
- `docs/cli.md` (new)
- `docs/ui.md` (new)
- `config.example.yaml`

## Touches
- none outside Owns.

## Acceptance
- proof: `test $(wc -l < README.md) -le 140 && grep -q "serve --demo" README.md && grep -q "/ui" README.md && ! grep -n '\bramsched\b' README.md docs/cli.md docs/config-reference.md docs/k8s-pod.md docs/langfuse-vela.md docs/modes.md docs/ui.md`
  (typo grep covers only the owned user-facing files; docs/plan and docs/work legitimately discuss the historical "ramsched" typo)
- proof: `python3 - <<'EOF'
import re,os
bad=[]
for f in ['README.md','docs/config-reference.md','docs/modes.md','docs/k8s-pod.md','docs/langfuse-vela.md','docs/cli.md','docs/ui.md']:
    for link in re.findall(r'\]\(([^)#]+?)(?:#[^)]*)?\)', open(f).read()):
        if link.startswith('http') or link.startswith('mailto'): continue
        p=os.path.normpath(os.path.join(os.path.dirname(f),link))
        if not os.path.exists(p): bad.append((f,link))
print('broken links:',bad); assert not bad
EOF`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/config -run TestLoadExampleConfig`

## Orchestrator checks
- Orchestrator: read the README as a stranger (skim path), verify every moved section exists in docs/, spot-check
  CLI transcripts against the real binary.
## Out of scope
- LICENSE (owner's decision at T22), AGENTS.md/.orchestra (orchestrator writes them), screenshots (orchestrator
  captures after T18; docs/ui.md describes states in text).
