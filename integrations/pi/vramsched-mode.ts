// vramsched-mode: toggle a vramsched model mode (for example the A4500 qwen/glimmer switch) from inside pi.
//
//   /a4500                 picker: active model marked, enter switches, esc cancels
//   /a4500 status          show active option/model and live state of each option
//   /a4500 glimmer         switch directly (server evicts the other model and wakes this one)
//
// Also registers a `vramsched_mode` tool so the agent can inspect/switch the mode when asked.
//
// Configuration:
//   VRAMSCHED_URL            scheduler base URL (default tries 127.0.0.1:18082, then the in-cluster Service, then 127.0.0.1:8080)
//   VRAMSCHED_ADMIN_TOKEN    admin bearer token (if vramsched auth is enabled)
//   VRAMSCHED_MODE           mode name (default "a4500")
//   VRAMSCHED_PI_CONFIG      optional JSON file (default ~/.config/vramsched/pi.json) with {url, token_env, token, mode}
//
// Switching is a real GPU model swap: the other option is evicted and the selected model is cold-loaded (seconds to
// ~2 min). Do not switch per request or in a loop.
// Lifecycle: no timers, no ctx held across awaits, never call process.exit.
// @ts-nocheck
import fs from "node:fs";
import path from "node:path";

const SWITCH_TIMEOUT_MS = 420_000;
const STATUS_TIMEOUT_MS = 15_000;
const DEFAULT_URLS = [
  "http://127.0.0.1:18082",
  "http://vramsched.inference.svc.cluster.local:8080",
  "http://127.0.0.1:8080",
];

function configPath() {
  return process.env.VRAMSCHED_PI_CONFIG || path.join(process.env.HOME || "", ".config/vramsched/pi.json");
}

function loadConfig() {
  try {
    return JSON.parse(fs.readFileSync(configPath(), "utf8")) || {};
  } catch {
    return {};
  }
}

function defaultMode() {
  const cfg = loadConfig();
  return String(process.env.VRAMSCHED_MODE || cfg.mode || "a4500").trim() || "a4500";
}

function baseUrls() {
  if (process.env.VRAMSCHED_URL) return [String(process.env.VRAMSCHED_URL).trim()].filter(Boolean);
  const cfg = loadConfig();
  if (cfg.url) return [String(cfg.url).trim()].filter(Boolean);
  return DEFAULT_URLS;
}

function adminToken() {
  if (process.env.VRAMSCHED_ADMIN_TOKEN) return process.env.VRAMSCHED_ADMIN_TOKEN;
  const cfg = loadConfig();
  if (cfg.token_env && process.env[cfg.token_env]) return process.env[cfg.token_env];
  return cfg.token || "";
}

async function request(pathname, { method = "GET", body, signal, timeoutMs = STATUS_TIMEOUT_MS } = {}) {
  const bases = baseUrls();
  const token = adminToken();
  let lastErr = null;
  for (const base of bases) {
    const url = base.replace(/\/+$/, "") + pathname;
    const timeoutSignal = AbortSignal.timeout(timeoutMs);
    const combined = signal ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal;
    const headers = {};
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (token) headers["Authorization"] = "Bearer " + token;
    let res;
    try {
      res = await fetch(url, {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: combined,
      });
    } catch (err) {
      lastErr = err;
      if (signal?.aborted) throw err;
      // URL-level failure (connection refused/timeout): try the next candidate.
      continue;
    }
    const text = await res.text();
    let data;
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { raw: text };
    }
    if (!res.ok) {
      const msg = data?.error?.message || data?.error || text || res.statusText;
      const err = new Error(`vramsched HTTP ${res.status}: ${msg}`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }
  const why = lastErr?.message || String(lastErr || "unreachable");
  throw new Error(
    `vramsched unreachable (tried ${bases.join(", ")}): ${why}. ` +
      `Set VRAMSCHED_URL, or run: kubectl --kubeconfig ~/.kube/malunggay-ai.yaml -n inference port-forward svc/vramsched 18082:8080`,
  );
}

function getMode(mode, signal) {
  return request(`/api/v1/modes/${encodeURIComponent(mode)}`, { signal, timeoutMs: STATUS_TIMEOUT_MS });
}

function switchMode(mode, option, signal) {
  return request(`/api/v1/modes/${encodeURIComponent(mode)}`, {
    method: "POST",
    body: { option },
    signal,
    timeoutMs: SWITCH_TIMEOUT_MS,
  });
}

function modeSummary(st) {
  const states = st.model_states || {};
  const options = st.options || {};
  const lines = [`${st.name} (alias ${st.alias}): active ${st.active_option} -> ${st.active_model}`];
  for (const opt of Object.keys(options).sort()) {
    const model = options[opt];
    const ms = states[model] || {};
    const mark = opt === st.active_option ? "●" : "○";
    const extra = [];
    if (ms.state) extra.push(ms.state);
    if (ms.in_flight) extra.push(`in_flight ${ms.in_flight}`);
    if (ms.gpu) extra.push(`gpu ${ms.gpu}`);
    lines.push(`  ${mark} ${opt.padEnd(10)} ${model}${extra.length ? " — " + extra.join(", ") : ""}`);
  }
  return lines.join("\n");
}

export default function vramschedModeExtension(pi) {
  pi.registerTool({
    name: "vramsched_mode",
    label: "vramsched mode",
    description:
      "Inspect or switch a vramsched model mode (e.g. the A4500 qwen/glimmer switch). Omit option to read status; " +
      "pass option to switch, which evicts the other option's model and cold-loads the selected one (seconds to ~2 min). " +
      "Do not switch repeatedly or per request.",
    parameters: {
      type: "object",
      properties: {
        mode: { type: "string", description: "Mode name (default a4500, or $VRAMSCHED_MODE)" },
        option: { type: "string", description: "Option to switch to (e.g. qwen, glimmer). Omit to inspect status." },
      },
      additionalProperties: false,
    },
    async execute(_id, params, signal) {
      const mode = String(params?.mode || defaultMode()).trim() || defaultMode();
      const option = String(params?.option || "").trim();
      if (!option) {
        const st = await getMode(mode, signal);
        return { content: [{ type: "text", text: modeSummary(st) }], details: { mode, status: st } };
      }
      const st = await switchMode(mode, option, signal);
      return {
        content: [{ type: "text", text: `Switched ${mode} to ${option}.\n${modeSummary(st)}` }],
        details: { mode, option, status: st },
      };
    },
  });

  pi.registerCommand("a4500", {
    description: "Toggle the A4500 mode via vramsched: picker, /a4500 <option>, or /a4500 status",
    handler: async (args, ctx) => {
      const mode = defaultMode();
      const arg = String(args || "").trim();
      const notify = (text, kind = "info") => {
        if (ctx?.ui?.notify) ctx.ui.notify(text, kind);
        else if (pi?.sendMessage) pi.sendMessage({ customType: "a4500-mode", content: text, display: true }, { triggerTurn: false });
      };
      const setFooter = (text) => {
        try {
          ctx?.ui?.setStatus?.("vramsched-mode", text);
        } catch {
          // footer status is best-effort
        }
      };

      try {
        if (arg === "status") {
          const st = await getMode(mode);
          setFooter(`${mode}: ${st.active_option}`);
          return notify(modeSummary(st), "info");
        }

        if (arg) {
          notify(`switching ${mode} to ${arg}… (evicts the other model; cold load can take seconds to ~2 min)`, "info");
          const st = await switchMode(mode, arg);
          setFooter(`${mode}: ${st.active_option}`);
          return notify(modeSummary(st), "info");
        }

        let st;
        try {
          st = await getMode(mode);
        } catch (err) {
          return notify(`a4500: ${err.message}`, "error");
        }
        setFooter(`${mode}: ${st.active_option}`);

        const opts = Object.keys(st.options || {}).sort();
        if (!ctx?.hasUI || !ctx?.ui?.select) {
          return notify(`${modeSummary(st)}\n\nswitch with /a4500 <option>`, "info");
        }
        const labels = opts.map((opt) => {
          const model = st.options[opt];
          const ms = st.model_states?.[model] || {};
          const mark = opt === st.active_option ? "●" : "○";
          const state = ms.state || "?";
          return `${mark} ${opt.padEnd(10)} ${model} — ${state}${opt === st.active_option ? " (loaded)" : ""}`;
        });
        const title = `A4500 mode — active ${st.active_option} (${st.active_model}) · enter switches, esc cancels`;
        const picked = await ctx.ui.select(title, labels);
        if (!picked) return;
        const index = labels.indexOf(picked);
        const option = opts[index];
        if (!option) return;
        if (option === st.active_option && st.model_states?.[st.options[option]]?.state === "Active") {
          return notify(`${option} is already the active loaded option`, "info");
        }
        if (ctx?.ui?.confirm) {
          const ok = await ctx.ui.confirm(
            `Switch ${mode} to ${option}?`,
            `This evicts ${st.active_option} (${st.active_model}) and cold-loads ${option} (${st.options[option]}). ` +
              `Requests in flight are refused, not interrupted.`,
          );
          if (!ok) return notify("cancelled", "info");
        }
        notify(`switching ${mode} to ${option}… (cold load can take seconds to ~2 min)`, "info");
        const st2 = await switchMode(mode, option);
        setFooter(`${mode}: ${st2.active_option}`);
        notify(modeSummary(st2), "info");
      } catch (err) {
        notify(`a4500: ${err.message}`, "error");
      }
    },
  });
}
