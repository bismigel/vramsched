# D31 — Config-driven auto routes and fallback

Status: implemented on branch feat/auto-route-fallback for review. Not deployed.

## Decision

Add an optional top-level routes map to VRAM Sched. Routes are exact,
client-facing model identifiers. The existing model, alias, and mode behavior is
unchanged when no route matches.

    routes:
      route:nitro:
        target: nitro
        fallback: auto
      route:reference:
        target: reference
        fallback: auto
      route:auto:
        candidates: [nitro, reference]
        policy: first-available
        wake_on_demand: true

A route with target is a preferred static lane. A route with candidates is an
auto route. target and candidates are mutually exclusive. Route names,
targets, and candidates are validated against model names, model aliases, mode
names, and mode aliases. Routes cannot target other routes, which prevents
recursive fallback graphs.

fallback accepts none (the default), auto, or route:auto. The latter two are
spellings of the same reference to the configured route:auto route. An auto
route cannot itself have a fallback. A static route with no fallback preserves
the existing error for its target.

## Selection and fallback

1. A static route tries its target first. If fallback is auto and that target
   is unavailable, it tries the auto candidates.
2. An auto route tries its configured candidates. Already-active candidates
   with no transition are preferred over unloaded candidates; configured order
   breaks ties within those groups.
3. wake_on_demand defaults to true. If false, unloaded candidates are skipped
   rather than woken. Static targets retain normal acquire behavior.
4. A failed canonical model is excluded for the rest of that request, including
   when it is reached through another alias. Candidate identifiers are also
   de-duplicated while building the plan.
5. Exhaustion of an auto or fallback-enabled route returns HTTP 503 with code
   no_available_route and details containing route and attempts. Attempt
   details include candidate, canonical model when known, error, and available
   mode/capacity details. Strict routes retain their original errors.
6. Fallback routes a request; it does not move or unload a model. Concurrent
   plain models may use different upstream models, commands, GPU targets, and
   default parameters. Admission and in-flight protections remain unchanged.

## HTTP and streaming contract

Configured routes are advertised in GET /v1/models and GET /v1/models/{id}.
Route objects include route: true and their target or candidates; auto objects
also include policy and wake_on_demand.

JSON inference requests are rewound between candidates. Local acquire failures
and failures before an upstream response can try the next candidate. A response
that has started is never replayed. Committed SSE requests try local candidates
with the existing keepalive comments and emit errors as event: error frames
followed by data: [DONE]. Mixed local/remote plans use the non-committed path;
remote forwarding retains its existing retry behavior. A remote transport
failure before any response may continue to a later candidate; once an
upstream response has started, it is final and is never replayed.

Strict single-target routes also work for multipart requests through the
existing path. Auto or fallback multipart requests return 503 with code
route_multipart_unsupported because the current multipart spool cannot be
replayed safely between candidates. Multipart replay is a follow-up, not a
silent loss of fallback.

## Reload and safety

Routes are optional and backward-compatible. Route maps are cloned and swapped
atomically with the other config-derived proxy maps on reload. Route-only
changes do not require model restarts. Model removal is rejected when the new
routes still reference that model directly, through an alias, or through a mode.
No in-flight request is cancelled by a route reload.

The implementation adds no credentials, literal secrets, new runtime
dependencies, or changes to authentication. It does not change Pi, Langfuse,
OpenWebUI, or deployed lane configuration. Those changes remain frozen until
this contract is reviewed.

## Initial limits and follow-ups

- Cross-host cluster enrollment and availability routing across different
  models on different hosts remain out of scope.
- Remote forwarding keeps its existing retry behavior. A transport failure
  before a response may fall through to a later candidate; a started upstream
  response is never replayed.
- Multipart auto/fallback replay is not implemented yet.
- There is no fan-out route that sends one request to multiple models, and no
  runtime topology-switching API in this slice.
- Pi model cleanup, the /a4500 plugin removal, and OpenWebUI route changes are
  deliberately not part of this branch.

## Acceptance evidence

The branch adds tests for strict YAML validation, unknown candidates and route
collisions, route-only reload diffs, protection of route-referenced models,
combined route/model removal, preferred-lane fallback, strict no-fallback
behavior, exhaustion without loops, canonical-alias deduplication,
wake_on_demand false, resident-first selection, streaming fallback, route
advertisement, direct-vs-strict JSON and committed-SSE error compatibility,
routed SSE cancellation/release ownership (including disconnect and
keepalive-write failure), multipart handling, metric labels, mode candidates,
and remote transport failover. The required full gate is:

    go build ./... && go vet ./... && go test -race -count=1 ./...
