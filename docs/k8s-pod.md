# Kubernetes, `k8s_pod` driver, and k3s deployment

Native Kubernetes Pod lifecycle driver (`k8s_pod`), the `deploy/k3s/` manifests, RBAC/NetworkPolicy/Ingress notes, and the malunggay-a4500 walkthrough. Back to [`README.md`](../README.md) · related: [`config-reference.md`](config-reference.md), [`modes.md`](modes.md), [`cli.md`](cli.md).

## `k8s_pod` (native Kubernetes Pod lifecycle)

Creates one Pod per model via the Kubernetes REST API (no `client-go`, no `kubectl`/port-forward):

```yaml
- name: qwen-4b-1660
  engine: k8s_pod
  gpu: "1"
  vram_mb: 4600
  startup_timeout: 3m
  k8s_pod:
    namespace: inference
    pod_name_prefix: vramsched-qwen-4b-1660
    image: ghcr.io/ggml-org/llama.cpp:server-cuda@sha256:...
    runtime_class: nvidia
    node_name: malunggay-ai
    container_port: 8000
    env: {}
    volume_mounts:
      - name: models
        pvc_name: models
        mount_path: /models
        read_only: true
```

- Auth: `k8s_pod.kubeconfig` if set, otherwise `KUBECONFIG`, otherwise in-cluster service account token/CA.
- `gpu` (index/UUID, not `auto`) defaults the injected GPU env (`gpu_env_var`, default `NVIDIA_VISIBLE_DEVICES`; override with `gpu_env_value`).
- `Acquire`: deletes any stale same-name Pod, creates the Pod, waits for `Running` + `podIP`, then polls `health_path`; fails fast on `Failed`/`Succeeded` or container `ImagePullBackOff`/`ErrImagePull`/`CreateContainerConfigError`/`CrashLoopBackOff`.
- `Release`: deletes the Pod with grace period derived from `shutdown_timeout` and waits until gone.

Additional `k8s_pod` block fields accepted by strict validation:

- `namespace` (default `default`), `pod_name_prefix` (default `vramsched-<sanitized model name>`), `image` (required), `image_pull_policy` (`Always`, `IfNotPresent`, or `Never`), `container_port` (default `8000`)
- `command`, `args`, `env`, `labels`, `node_name`, `service_account`, `priority_class_name`, `kubeconfig`, `runtime_class`
- `volume_mounts`: each entry needs `name` and `mount_path`, and exactly one source of `pvc_name`, `host_path`, or `empty_dir: true`; optional `read_only`
- `resources.requests` / `resources.limits`: string quantities such as `cpu`, `memory`, and `nvidia.com/gpu`
- `resource_claims`: optional DRA references; each entry needs a unique `name` and exactly one of `resource_claim_name` (existing ResourceClaim) or `resource_claim_template_name` (ResourceClaimTemplate). The pod spec gains matching `resourceClaims` plus container `resources.claims` (name-only entries); classic requests/limits are preserved. Requires a DRA-enabled cluster and pre-existing claim objects — vramsched never creates them.
- `adopt_running` (default `true`): adopt an already-running healthy same-name pod across restarts
- `gpu_env_var` (default `NVIDIA_VISIBLE_DEVICES`) / `gpu_env_value`
- Templates (`templates:` + `models[].template`) merge `k8s_pod` field-wise; see [`config-reference.md`](config-reference.md#templates).

## Multi-node k3s

The repo ships:

- [`deploy/k3s/scheduler-deployment.yaml`](../deploy/k3s/scheduler-deployment.yaml) — central scheduler Deployment + shared ConfigMap (`central_only: true`)
- [`deploy/k3s/node-agent-daemonset.yaml`](../deploy/k3s/node-agent-daemonset.yaml) — per-node telemetry/engine agent DaemonSet with GPU device/sysfs mounts
- [`deploy/k3s/service.yaml`](../deploy/k3s/service.yaml) — `vramsched` ClusterIP Service (+ headless node-agent Service)
- [`deploy/k3s/malunggay-a4500-example.yaml`](../deploy/k3s/malunggay-a4500-example.yaml) — full standalone single-node reference manifest (RBAC, NetworkPolicies, Ingress, modes, k8s_pod resources)
- Multi-stage [`Dockerfile`](../Dockerfile) producing `vramsched` and `node-agent`

```bash
# Optional but recommended for placement visibility:
kubectl label node <nvidia-node> gpu.vendor=nvidia vramsched.io/enabled=true
kubectl label node <amd-node>    gpu.vendor=amd    vramsched.io/enabled=true

kubectl apply -f deploy/k3s/
kubectl rollout status deployment/vramsched
kubectl get pods -o wide
vramsched status --scheduler http://<scheduler-url>
```

Each node agent:

1. Detects local telemetry (NVIDIA/AMD/RAM) and its `gpu.vendor` (or `mixed` plus `gpu.nvidia`/`gpu.amd` labels) if not explicitly labeled.
2. Filters the shared model list by each model's `node_selector`.
3. Runs local engines/proxy and sends periodic heartbeats (`POST /api/v1/nodes/heartbeat`) with vendor, aggregate + per-GPU VRAM, `MemAvailable`, model states, queued counts, reserve VRAM totals/by-GPU, and the agent endpoint. State transitions also push a debounced immediate heartbeat.
4. Serves local `/v1/*` requests, `/status`, admin model controls, and `/v1/leases` on its agent port (`:8090`).

Central placement (`internal/scheduler/scorer.go`) hard-filters by `node_selector`, model presence (`RequireModel`), and per-GPU total VRAM, then soft-scores:

- `+100` model already `Active` on that node
- `+50` model `SleepingL1` on that node
- `+20` fits in live free VRAM minus lease reservations without eviction
- `-10` per queued or optimistic in-flight request on that node

Requests for a model not hosted locally are forwarded to the highest-scoring live node agent advertising that model. The central proxy tracks optimistic in-flight counts between heartbeats and retries the next eligible node on dial/connect failure before response headers are written (JSON bodies are rewindable via `GetBody`; multipart bodies attempt only the top node).

### Manifest notes: RBAC, probes, NetworkPolicy, Ingress

- **Scheduler Deployment** (`scheduler-deployment.yaml`): `central_only: true` with a mock model config; runs as non-root UID 65532 with read-only root filesystem and `/tmp` emptyDir. Probes hit public `/healthz`; the container exposes `:8080`.
- **Node-agent DaemonSet** (`node-agent-daemonset.yaml`): ServiceAccount `vramsched-node-agent` with a Role granting `get,list,watch,create,delete` on `pods` (for `k8s_pod`). If engine Pods live in another namespace (for example `inference`), create the same Role/RoleBinding there. It mounts host `/proc/meminfo`, `/sys`, and `/dev` for telemetry/GPU access; `/proc/meminfo` is mounted at `/host/proc/meminfo`, so point `telemetry.meminfo_path` at `/host/proc/meminfo` when overriding the config. NVIDIA GPU nodes need `runtimeClassName: nvidia` (currently commented in the DaemonSet) or host `/dev` + NVIDIA runtime injection; ROCm nodes use `/dev/kfd` and `/dev/dri`.
- **Services** (`service.yaml`): `vramsched` ClusterIP on port 80 -> container port 8080, plus a headless `vramsched-node-agents` Service on port 8090.
- **RBAC** (`malunggay-a4500-example.yaml`): ServiceAccount `vramsched` in namespace `inference` plus Role/RoleBinding `vramsched-pods` with `get,list,watch,create,delete` on `pods`. `k8s_pod` uses this service account token/CA in-cluster; no `client-go` or cluster-admin is needed.
- **NetworkPolicy** (`malunggay-a4500-example.yaml`): `allow-to-vramsched` permits ingress to the scheduler on TCP 8080 only from namespaces labeled `ai-gateway` (LiteLLM) and `ingress-nginx`; `allow-vramsched-to-managed-pods` permits the scheduler to reach managed engine Pods labeled `vramsched.bismigel.dev/managed: "true"` on TCP 8000. Adapt namespace labels to your cluster.
- **Ingress** (`malunggay-a4500-example.yaml`): optional nginx Ingress for `https://vramsched.lan` exposing the admin/mode API with `proxy-read-timeout`/`proxy-send-timeout` set to `420` seconds so long cold starts and SSE streams are not cut off; protect it with `VRAMSCHED_ADMIN_TOKEN` from Secret `vramsched-auth`.
- **Secrets**: the manifest expects Secret `vramsched-auth` with key `VRAMSCHED_ADMIN_TOKEN` (via `envFrom`); the ConfigMap names only `admin_token_env: VRAMSCHED_ADMIN_TOKEN`.

### malunggay-a4500-example walkthrough

The reference manifest deploys vramsched into the `inference` namespace to own GPU 0 exclusively and manage two mutually exclusive `k8s_pod` models — Qwen (`qwen4-35b-a3b`) and Glimmer (`Muse-Glimmer-1.5-30B`) — behind mode `a4500` (alias `local-a4500`).

1. **Prerequisites on the cluster** (also listed at the top of the manifest):
   - Replace any ArgoCD-managed static Deployment that holds GPU 0 (for example `llm-qwen4`) so vramsched owns the GPU 0 pod lifecycle exclusively.
   - Create Secret `vramsched-auth` in namespace `inference` with key `VRAMSCHED_ADMIN_TOKEN`.
   - Containerize Glimmer (`basalt`) into an image with the Nix/CUDA runtime and replace `ghcr.io/bismigel/basalt-ampere:latest` in the manifest.
   - Update LiteLLM `local-a4500` (and the `local-pool` `.85` member) to point at `http://vramsched.inference.svc.cluster.local:8080/v1`, model `openai/local-a4500`, timeout `300`, and drop Qwen-only sampling/thinking overrides from LiteLLM (they live in `default_params` per model in the manifest).
2. **Apply the manifest**: `kubectl apply -f deploy/k3s/malunggay-a4500-example.yaml`. It creates the ServiceAccount/Role/RoleBinding, ConfigMap, Deployment (Recreate strategy, `emptyDir` for `/var/lib/vramsched` mode state and `/tmp`), Service, NetworkPolicies, and optional Ingress.
3. **Config highlights**:
   - `telemetry.gpu: none`: the in-cluster baseline pod cannot mount host `nvidia-smi`; mode exclusivity and `k8s_pod` `nvidia.com/gpu: "1"` handle GPU 0 ownership cleanly.
   - `scheduler.mode_state_file: /var/lib/vramsched/modes.json` persists the selected mode across container restarts (swap `emptyDir` for a small PVC if you need persistence across node reboots).
   - Both models set `k8s_pod.resources.requests/limits` including `nvidia.com/gpu: "1"`, `runtime_class: nvidia`, `adopt_running: true`, model-scoped `default_params`, and a Qwen `/completion` warmup call. Glimmer mounts `empty_dir` at `/data` and `/tmp` plus the shared `models` PVC.
   - `modes.a4500`: default `qwen`, `keep_warm: true`, `auto_wake: true`, options `qwen: qwen4-35b-a3b` and `glimmer: Muse-Glimmer-1.5-30B`.
4. **Verify and switch**:
   ```bash
   kubectl -n inference rollout status deployment/vramsched
   kubectl -n inference get pods -o wide
   curl -s http://vramsched.inference.svc.cluster.local:8080/healthz
   # from a host that can reach the Service or via Ingress:
   vramsched mode status a4500
   vramsched mode set a4500 glimmer
   ```
5. **Rollback**: switch the mode to `off` (or restore the previous static Deployment) before removing vramsched; `Release` deletes adopted/managed engine Pods with a grace period derived from `shutdown_timeout`.
