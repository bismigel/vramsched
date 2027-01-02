# Static and auto routes

Routes are optional exact model identifiers configured at the top level. They
let a client keep one stable name while VRAM Sched owns the lane policy. See
[the D31 contract](plan/auto-routes.md) for the complete decision record.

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

- target defines a preferred static model or mode identifier.
- candidates defines an auto route. Candidates are model or mode identifiers,
  not other routes.
- fallback: auto appends route:auto candidates after a static target fails.
  fallback: none (the default) keeps the route strict.
- first-available prefers active candidates with no transition, then candidates
  that may need waking. Configured order breaks ties within each of those two
  groups; it does not override resident-first selection.
- wake_on_demand: false skips unloaded candidates instead of waking them.

A failed canonical model is skipped for the rest of the request, including
through another alias. Exhaustion returns 503 no_available_route with attempt
details. Strict routes keep their original target error.

Routes appear in /v1/models and /v1/models/{id}. JSON inference requests can
fall back between candidates; committed SSE streams try local candidates with
keepalives. Strict single-target multipart routes use the existing path, but
auto/fallback multipart requests return route_multipart_unsupported because
multipart bodies are not replayable in this slice.

Route maps reload atomically. A model referenced by a new route cannot be
removed during reload. No route matching means the existing model, alias, and
mode behavior is unchanged.
