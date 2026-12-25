---
id: T06
title: Native k8s_pod engine driver and k3s DaemonSet/Deployment fixes
status: done
depends: T02
delegation: worker
wave: 2
---
## Goal
Add a native `k8s_pod` lifecycle driver using Go's stdlib `net/http` against the Kubernetes Pod REST API (no `client-go` dependency bloat) so k3s model pods can be created, health-checked over Pod IP, and deleted on eviction without bash/`kubectl port-forward` scripts, and fix the k3s DaemonSet/Deployment manifests for real NVIDIA and ROCm GPU nodes.

## Decisions
Implements **D8 (`k8s_pod` driver + manifests)** (`docs/plan/decisions.md`).

1. **Native Kubernetes Pod driver (`internal/driver/k8s_pod.go`, new):**
   - Struct `K8sPodOptions`:
     ```go
     type K8sPodOptions struct {
         ID                string
         Namespace         string            // default "default"
         PodName           string            // default "vramsched-" + sanitized ID (DNS-1123 <= 63 chars)
         Image             string            // required
         Command           []string
         Args              []string
         Env               map[string]string
         ContainerPort     int               // default 8000
         RuntimeClass      string
         NodeName          string
         ServiceAccount    string
         Kubeconfig        string            // empty = in-cluster (/var/run/secrets/kubernetes.io/serviceaccount)
         Labels            map[string]string
         VolumeMounts      []K8sVolumeMount
         GPUEnvVar         string            // default "NVIDIA_VISIBLE_DEVICES"
         GPUEnvValue       string
         VRAMRequiredMB    int64
         HostRAMRequiredMB int64
         StartupTimeout    time.Duration     // default 3m
         ShutdownTimeout   time.Duration     // default 15s
         HealthPath        string            // default "/health"
         HealthInterval    time.Duration     // default 500ms
         APIServerURL      string            // optional override for unit tests (skips kubeconfig/in-cluster)
         APIClient         *http.Client      // optional override for unit tests
         HealthClient      *http.Client      // optional override for unit tests
         EndpointBuilder   func(podIP string, port int) string // optional override for unit tests
     }
     ```
   - Implements `EngineDriver`, `SupportsState(target State) bool` (only `StateUnloaded`), `Endpoint() string`, and `Close(ctx context.Context) error`.
   - **Kubernetes auth loading (stdlib only, no `client-go`):**
     - If `APIServerURL != ""`: use it with `APIClient` (test path).
     - Else if `Kubeconfig != ""`: parse YAML kubeconfig (`gopkg.in/yaml.v3`, already in `go.mod`!) supporting `current-context`, `clusters[].cluster.{server,certificate-authority,certificate-authority-data,insecure-skip-tls-verify}`, and `users[].user.{token,client-certificate,client-certificate-data,client-key,client-key-data}`.
     - Else: read in-cluster config from `KUBERNETES_SERVICE_HOST` + `KUBERNETES_SERVICE_PORT`, `/var/run/secrets/kubernetes.io/serviceaccount/token`, and `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`.
   - **Lifecycle:**
     - `Acquire(ctx)`:
       1. Lock `opMu`. If `StateActive`, return cached `endpoint`.
       2. Set `StateStarting`.
       3. Best-effort `DELETE /api/v1/namespaces/{ns}/pods/{name}?gracePeriodSeconds=0` (ignore 404) and wait briefly if still terminating, so stale pods never cause 409 Conflict.
       4. `POST /api/v1/namespaces/{ns}/pods` with labels `app.kubernetes.io/managed-by: vramsched`, `vramsched.bismigel.dev/model: <sanitized-id>` plus user labels; `restartPolicy: Never`; `runtimeClassName` if set; `nodeName` if set; `serviceAccountName` if set; container with `image`, `command`, `args`, `ports`, `env` (injecting `GPUEnvVar=GPUEnvValue` when `GPUEnvValue != ""`), and `volumeMounts`/`volumes` (PVC or hostPath).
       5. Poll `GET /api/v1/namespaces/{ns}/pods/{name}` every `HealthInterval` until `status.phase == "Running"` and `status.podIP != ""`. Fail immediately if `status.phase == "Failed"` or `"Succeeded"` or container `waiting.reason` is `ImagePullBackOff`/`ErrImagePull`/`CreateContainerConfigError`.
       6. Build endpoint `http://<podIP>:<containerPort>` (or via `EndpointBuilder`), poll `GET <endpoint><healthPath>` until HTTP `2xx` (also re-checking Pod phase periodically so an OOMKilled/CrashLoop container fails fast instead of waiting for `StartupTimeout`).
       7. On any failure or `ctx.Done()`: best-effort `DELETE` the pod, reset `StateUnloaded`, return error.
       8. On success: store `endpoint`, set `StateActive`, return `endpoint`.
     - `Release(ctx, target)` / `Close(ctx)`:
       1. Only supports `StateUnloaded`.
       2. Set `StateStopping`, send `DELETE /api/v1/namespaces/{ns}/pods/{name}` with `gracePeriodSeconds` derived from `ShutdownTimeout`, poll `GET` until 404 (or `ctx.Done()`), clear `endpoint`, set `StateUnloaded`.
     - `State(ctx)`: returns cached state (`StateUnloaded`/`StateStarting`/`StateActive`/`StateStopping`).

2. **k3s Manifest & Dockerfile fixes:**
   - `deploy/k3s/node-agent-daemonset.yaml`:
     - Add commented/documented `runtimeClassName: nvidia` note (or split guidance for NVIDIA vs ROCm nodes) and add RBAC (`ServiceAccount`, `Role`, `RoleBinding` granting `get,list,watch,create,delete` on `pods` in namespace for `k8s_pod` driver).
     - Add `readinessProbe` and `livenessProbe` on `GET /healthz` port `agent-http` (`8090`).
     - Set explicit `emptyDir.sizeLimit: 1Gi` on `/tmp` (prevents multipart audio spooling from filling node root disk).
   - `deploy/k3s/scheduler-deployment.yaml`:
     - Remove unnecessary `host-proc-meminfo` and `host-sys` hostPath mounts from the `central_only: true` scheduler Deployment (only needed on node-agent, not GPU-less central scheduler), and set `emptyDir.sizeLimit: 1Gi` on `/tmp`.
     - Add `ServiceAccount` reference if using `k8s_pod` on single-node scheduler.
   - `Dockerfile`:
     - Keep minimal `debian:bookworm-slim`, add `HEALTHCHECK` or document `runtimeClassName: nvidia` injecting `nvidia-smi` into container PATH (`/usr/bin/nvidia-smi`). Ensure `/usr/local/bin/vramsched` and `/usr/local/bin/node-agent` both remain present.

## Owns
- `internal/driver/k8s_pod.go` (new)
- `internal/driver/k8s_pod_test.go` (new)
- `deploy/k3s/node-agent-daemonset.yaml`
- `deploy/k3s/scheduler-deployment.yaml`
- `Dockerfile`

## Touches
- None outside `Owns` (wiring `EngineK8sPod` into `internal/app/app.go` happens in `T09`).

## Acceptance
- proof: `go test -race -count=1 -v ./internal/driver/...`
- proof: `go vet ./... && go test -race -count=1 ./...`
- Unit tests in `internal/driver/k8s_pod_test.go` (using `httptest.Server` for mock k8s API + mock engine health server) must cover:
  1. Happy path `Acquire`: deletes any stale pod -> creates Pod with expected `runtimeClassName`, `nodeName`, `NVIDIA_VISIBLE_DEVICES`, PVC volumeMount -> polls Pending -> Running with PodIP -> polls `/health` -> returns endpoint and `StateActive`.
  2. `Release(StateUnloaded)` sends `DELETE` and waits for 404 -> `StateUnloaded`.
  3. Pod entering `Failed` phase or `ImagePullBackOff` fails fast and deletes the pod.
  4. `ctx` cancellation during startup cleans up the pod and leaves `StateUnloaded`.
  5. Kubeconfig YAML parsing loads server URL, token, and CA data cleanly from a temp kubeconfig file.

## Out of scope
- Wiring `EngineK8sPod` in `internal/app/app.go` (`T09`).
- Live cluster pod creation tests (run by orchestrator in Phase 4).
