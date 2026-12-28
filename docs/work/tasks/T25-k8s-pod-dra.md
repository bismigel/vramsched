---
id: T25
title: k8s_pod DRA resourceClaims support
status: draft
depends: T24
delegation: split
wave: 9
---
## Goal
Operators can reference an existing Kubernetes DRA ResourceClaim or ResourceClaimTemplate from a k8s_pod model, alongside classic nvidia.com/gpu resources, without client-go or creating claim objects.

## Decisions
- D29. Read `docs/plan/decisions.md` row D29. This is a split task: orchestrator reviews the PodSpec and validation design and proves the mock API manifest.
- Strict opt-in config. Empty or absent claims must produce exactly the same Pod manifest as before.
- Add to internal/config:
  ```go
  type K8sPodResourceClaim struct {
      Name                      string `yaml:"name"`
      ResourceClaimName         string `yaml:"resource_claim_name"`
      ResourceClaimTemplateName string `yaml:"resource_claim_template_name"`
  }
  ```
  Add `ResourceClaims []K8sPodResourceClaim `yaml:"resource_claims"`` to K8sPodConfig.
- Validation: every claim name must be non-empty after trimming and unique within the model's list. Exactly one of `resource_claim_name` or `resource_claim_template_name` must be non-empty after trimming; both set or neither set is an error naming the model and claim. Unknown YAML fields remain rejected.
- Driver: define the equivalent driver-level claim struct, add `ResourceClaims` to K8sPodOptions and K8sPodDriver, deep-copy the slice/strings, and map config claims to driver claims in app.buildDriver. Do not import config into driver.
- Pod manifest: preserve config order and append one PodSpec `resourceClaims` entry per claim:
  - existing claim: `{"name": claim.Name, "resourceClaimName": claim.ResourceClaimName}`
  - template: `{"name": claim.Name, "resourceClaimTemplateName": claim.ResourceClaimTemplateName}`
  Ensure the engine container has a `resources` map when claims are present and set `resources.claims` to one `{"name": claim.Name}` entry per claim, in the same order. Preserve existing requests/limits, including nvidia.com/gpu. With no claims, do not add PodSpec resourceClaims or container resources.claims.
- The driver only references existing objects through the Pod API. It does not create ResourceClaim or ResourceClaimTemplate objects, does not add resource.k8s.io API calls, and does not add client-go or dependencies.

## Owns
- `internal/config/config.go`
- `internal/config/config_test.go`
- `internal/driver/k8s_pod.go`
- `internal/driver/k8s_pod_test.go`
- `internal/app/app.go`
- `config.example.yaml`
- `docs/k8s-pod.md`
- `docs/config-reference.md`

## Touches
- `internal/app/app.go`: ONLY the k8s_pod options mapping for ResourceClaims.
- Do not edit proxy, manager, scheduler, lease, or SSE code.

## Acceptance
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go build ./... && go vet ./... && go test -race ./...`
- proof: `export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH && go test -race ./internal/config ./internal/driver -run 'Test.*ResourceClaim|TestLoadExampleConfig' -v`
- Tests must cover: existing ResourceClaim reference; ResourceClaimTemplate reference; classic requests/limits plus resources.claims in one manifest; empty claims preserving the old manifest; duplicate/empty names; both reference fields set; neither reference field set; and the createPod request body containing the expected PodSpec resourceClaims and container resources.claims.
- Orchestrator: review the PodSpec DRA shape and mock API request body. No live cluster changes.

## Out of scope
- Creating ResourceClaim/Template objects, RBAC changes, live cluster deployment, client-go, and proxy changes.
