# `/ui` dashboard

`vramsched` embeds a single-file vanilla HTML/CSS/JS dashboard (no Node build step, no CDN, no external requests) served at `GET /ui` and `GET /ui/`. The HTML is a public static asset and contains no daemon data or token; every data and control call it makes goes to an admin-scoped API. Back to [`README.md`](../README.md) · design reference: [`plan/wireframes/ui.html`](plan/wireframes/ui.html).

## Panels

- **Header**: daemon URL, last-update clock, live/paused/stale/auth-required status dot, pause (`⏸`), refresh (`↻`), theme toggle (`◐`), and token (`token…`) buttons. A `demo` badge appears when `GET /status` reports `"demo": true` (for example under `vramsched serve --demo`).
- **GPU & Host RAM** (from `/debug/telemetry`): one bar per GPU with solid engine-used VRAM and a hatched lease-reserved overlay plus free VRAM; a `MemAvailable / MemTotal` host RAM bar (never `MemFree`). GPU names are never truncated and values wrap under the bar.
- **Modes** (from `/api/v1/modes`): one card per mode showing alias, active option/model, option buttons plus `off`, active option marked `✓`. Clicking an option asks for confirmation (`confirm()`) before `POST /api/v1/modes/{name}` with `{option}`. While switching, a warning banner shows the target, phase, elapsed/phase elapsed, and ETA when the optional `switching_*` / `eta_seconds` / `wake_benchmark` fields are present; when no benchmark exists it shows `ETA unknown` rather than inventing numbers; when those fields are absent it shows a plain `switching…` banner. Option buttons are locked while switching; a progress bar uses `elapsed/(elapsed+eta)` when ETA is known and an indeterminate stripe otherwise.
- **Models** (from `/status`): state pill colors (Active green, Starting amber, SleepingL1/L2 blue, Unloaded grey, errors red), GPU, VRAM, in-flight/queued counters, transition + elapsed when present, and actions `wake`, `sleep`, `unload` posting to `/api/v1/models/{id}/{action}`. Actions are disabled during transitions; `unload` asks for confirmation first.
- **Leases** (from `/v1/leases`): table of lease id, GPU, VRAM, expiry countdown/clock, and a `delete` button (confirms, then `DELETE /v1/leases/{id}`). Lease creation remains CLI/API-only.

## Polling and update behavior

- Polls `/status`, `/debug/telemetry`, `/api/v1/modes`, and `/v1/leases` every 2 seconds (via `Promise.allSettled`, no-store) and pauses while `document.hidden` or when the user presses pause.
- If only some requests fail, the banner says `partial update failed` and the last-good panels stay visible greyed out with the last-good timestamp; controls are disabled while unreachable.
- If all requests fail/unreachable, the banner says `daemon unreachable` and polling continues every 2 seconds.

## Token handling (sessionStorage only)

- Admin auth: on any 401 the token prompt appears (`🔒 This daemon requires an admin token...`) with a password input, `save & retry`, and `clear token`. The token is stored **only in `sessionStorage`** under `vramsched_admin_token` (per-tab, never `localStorage`, never in the URL, never in the HTML) and sent as `Authorization: Bearer <token>` on every fetch.
- `clear token` removes it from sessionStorage and re-prompts. Polling backs off to every 5 seconds while unauthenticated so there is no retry storm.
- A 401 from a control action re-opens the prompt; other failed POST/DELETE actions show `error.message` inline in a temporary action-error banner.
- The theme preference also lives in sessionStorage (default follows `prefers-color-scheme`).

## Phone use and responsive layout

- Below 640px the dashboard becomes a single column in order: header → GPUs → modes → models → leases (mode switching is the primary phone action). At 400px there is no horizontal scroll; model and lease rows collapse into stacked cards with `data-label` fields, buttons keep at least 40px touch targets, and the header controls collapse to compact icons.
- Both light and dark themes are complete; the body uses the system font stack.

## Empty and error states

- `telemetry.gpu: none` (the demo default): GPUs panel shows `no GPU telemetry (gpu: none) — model admission runs without VRAM limits.` while the Host RAM bar still renders.
- No telemetry snapshot at all: `telemetry unavailable`; host RAM `host RAM telemetry unavailable` when total is 0.
- `no active leases`, `no modes configured`, and `no models configured` are rendered instead of blank panels.
- Unauthenticated state shows the token prompt and keeps the header dot as `auth required`; partial/full fetch failures show the banner and staleness timestamp described above.
