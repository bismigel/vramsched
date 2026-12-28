---
id: T14
title: GoReleaser binaries, release workflow, docker-compose quickstart
status: ready
depends: none
delegation: worker
wave: 1
---
## Goal
Someone can install a static `vramsched` binary from GitHub Releases (linux/darwin × amd64/arm64) without a Go
toolchain, and single-node users can `docker compose up` without k3s.

## Decisions
- D15 (release), D23 (compose). Read `docs/plan/decisions.md`.
- `.goreleaser.yaml` (schema `version: 2`): one build — id/main `./cmd/scheduler`, binary `vramsched`,
  `env: [CGO_ENABLED=0]`, goos `[linux, darwin]`, goarch `[amd64, arm64]`,
  ldflags `-s -w -X main.version={{.Version}} -X main.commit={{.ShortCommit}}`.
  Archives tar.gz, name `vramsched_{{.Os}}_{{.Arch}}`; checksums `checksums.txt`; release to GitHub
  (owner bismigel, repo vramsched); changelog from GitHub. No Windows, no node-agent binary (image-only).
  NOTE: `main.version`/`main.commit` vars are added by T12 (wave 2). `-X` against a not-yet-existing symbol is a
  linker no-op, so T14 can land first; the first real release (T22) happens after T12. Use exactly those names.
- `.github/workflows/release.yml`: trigger `push: tags: ["v*"]`; `permissions: contents: write`; steps:
  checkout (fetch-depth 0), setup-go (go-version-file go.mod), `goreleaser/goreleaser-action@v6`
  (distribution goreleaser, version v2, args `release --clean`), env GITHUB_TOKEN = secrets.GITHUB_TOKEN.
  Do NOT modify ci.yml.
- `deploy/docker-compose.yml` (~25 lines, comments count): service `vramsched`,
  image `ghcr.io/bismigel/vramsched:latest`, ports `"8080:8080"`,
  volumes `./config.yaml:/etc/vramsched/config.yaml:ro`, restart unless-stopped,
  healthcheck test `["CMD", "/usr/local/bin/vramsched", "status", "--scheduler", "http://127.0.0.1:8080"]`
  (binary path verified in Dockerfile; interval 10s, timeout 5s, retries 5, start_period 10s).
  Commented blocks: (1) NVIDIA GPU reservation (`deploy.resources.reservations.devices` with driver nvidia,
  count all, capabilities [gpu]), (2) demo override (`command: ["serve", "--demo"]` + remove the volume).
  The image's default CMD is already `serve --config /etc/vramsched/config.yaml` — do not set command explicitly.

## Owns
- `.goreleaser.yaml` (new)
- `.github/workflows/release.yml` (new)
- `deploy/docker-compose.yml` (new)

## Touches
- none. README/docs mentions are T21; main.go version vars are T12.

## Acceptance
- proof: `cd /mnt/dev/projects/vramsched && cat > /tmp/t14-yaml-check.go <<'EOF'
package main
import ("fmt";"os";"gopkg.in/yaml.v3")
func main(){ for _,f:=range os.Args[1:]{ b,err:=os.ReadFile(f); if err!=nil{fmt.Println(err);os.Exit(1)}; var v any; if err:=yaml.Unmarshal(b,&v);err!=nil{fmt.Println(f,err);os.Exit(1)} }; fmt.Println("yaml ok") }
EOF
go run /tmp/t14-yaml-check.go .goreleaser.yaml .github/workflows/release.yml deploy/docker-compose.yml`
  (run from the worktree root; yaml.v3 is already a direct dependency — the sandbox has no PyYAML/docker)
- Orchestrator: compose syntax + healthcheck binary path review (no docker/podman on this host — validate
  `docker compose config` on a docker-capable machine or in CI at T22); `goreleaser check` via
  `go run github.com/goreleaser/goreleaser/v2@latest check` before tagging v0.3.0 (T22); ldflags names match T12's vars.

## Out of scope
- Tagging/releasing (T22, owner's go), README quickstart text (T21), version subcommand (T12).
