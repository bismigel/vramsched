# vramsched Task Board

Environment note for Go race tests on `malunggay-ai`:
```bash
export PATH=/nix/store/2kc8y3acq22x2s36q52haxkagvvkj8ag-gcc-wrapper-16.2.0/bin:$PATH
```

## Wave 1 — Foundations (parallel)
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T01 | Per-GPU telemetry, mixed-vendor collection, AMD unit parsing, and TTL cache | worker | none | done | [T01-per-gpu-telemetry.md](tasks/T01-per-gpu-telemetry.md) |
| T02 | Config schema extensions for per-GPU targeting, eviction tuning, aliases, limits, and auth | worker | none | done | [T02-config-schema-extensions.md](tasks/T02-config-schema-extensions.md) |

## Wave 2 — Drivers & Core Scheduling
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T03 | Process crash detection, structured subprocess logging, and vllm_sleep hardening | worker | T01 T02 | done | [T03-driver-hardening.md](tasks/T03-driver-hardening.md) |
| T04 | Per-GPU serialized admission, cross-model priority queue, pending VRAM, and fail-fast eviction | split | T01 T02 | done | [T04-per-gpu-admission-priority.md](tasks/T04-per-gpu-admission-priority.md) |
| T06 | Native k8s_pod engine driver and k3s DaemonSet/Deployment fixes | worker | T02 | done | [T06-k8s-pod-driver-manifests.md](tasks/T06-k8s-pod-driver-manifests.md) |

## Wave 3 — FSM Recovery, Multi-Node & Gateway
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T05 | FSM crash recovery, RAM-aware idle sweeper, two-stage L2 TTL, orphan-wake abort, and queue cap | split | T02 T03 T04 | done | [T05-fsm-crash-recovery-sweeper.md](tasks/T05-fsm-crash-recovery-sweeper.md) |
| T07 | Multi-node leases, per-GPU heartbeats, central placement fidelity, and immediate state push | worker | T01 T04 | done | [T07-multinode-leases-routing.md](tasks/T07-multinode-leases-routing.md) |

## Wave 4 — Proxy Surface, Auth, Observability & Wiring
| ID | Title | Delegation | Depends | Status | File |
|---|---|---|---|---|---|
| T08 | OpenAI API coverage, model aliases/rewriting, multipart cap, auth middleware, failover, and admin controls | split | T02 T05 T07 | done | [T08-gateway-api-aliases-auth.md](tasks/T08-gateway-api-aliases-auth.md) |
| T09 | Race-free Prometheus collector, extended metrics, OTel status, full app wiring, CLI, and README | worker | T01 T02 T03 T04 T05 T06 T07 T08 | done | [T09-observability-wiring-cli.md](tasks/T09-observability-wiring-cli.md) |

## Dependency Graph

```text
T01 ──┬──► T03 ──┐
      ├──► T04 ──┼──► T05 ──┐
      │     │    │          ├──► T08 ──┐
      │     └────┼──► T07 ──┘          ├──► T09
T02 ──┼──────────┤                     │
      └──────────┴──► T06 ─────────────┘
```
