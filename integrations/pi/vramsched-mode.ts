// vramsched-mode: toggle a vramsched model mode (for example the A4500 qwen/glimmer switch) from inside pi.
//
//   /a4500                 picker: active option and live engine state shown, enter switches, esc cancels
//   /a4500 status          show active option/model and live state of each option
//   /a4500 list            list all configured vramsched modes
//   /a4500 glimmer         switch directly (with confirmation; evicts the other model and wakes this one)
//   /a4500 off             unload the GPU and put the mode in off state (with confirmation)
//
// Also registers a `vramsched_mode` tool so the agent can inspect mode status, or request a switch
// (which ALWAYS requires interactive confirmation via ctx.ui.confirm and refuses headless switches).
//
// Configuration:
//   VRAMSCHED_URL            scheduler base URL (default tries 127.0.0.1:18082, 127.0.0.1:8080, then in-cluster Service)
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
// Local host endpoints first so host-side pi never stalls waiting on unresolvable .svc.cluster.local DNS.
const DEFAULT_URLS = [
  "http://127.0.0.1:18082",
  "http://127.0.0.1:8080",
  "http://vramsched.inference.svc.cluster.local:8080",
];

// Best-effort cache of known option names for tab completion (populated on first status fetch).
let cachedOptions = ["qwen", "glimmer"];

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
      `Set VRAMSCHED_URL (e.g. https://vramsched.lan), or run: ` +
      `kubectl --kubeconfig ~/.kube/malunggay-ai.yaml -n inference port-forward svc/vramsched 18082:8080`,
  );
}

async function listModes(signal) {
  return request("/api/v1/modes", { signal, timeoutMs: STATUS_TIMEOUT_MS });
}

async function getMode(mode, signal) {
  const st = await request(`/api/v1/modes/${encodeURIComponent(mode)}`, { signal, timeoutMs: STATUS_TIMEOUT_MS });
  const opts = Object.keys(st?.options || {}).sort();
  if (opts.length > 0) cachedOptions = opts;
  return st;
}

function switchMode(mode, option, signal) {
  return request(`/api/v1/modes/${encodeURIComponent(mode)}`, {
    method: "POST",
    body: { option },
    signal,
    timeoutMs: SWITCH_TIMEOUT_MS,
  });
}

function activeLabel(st) {
  if (st.switching) return `switching -> ${st.switching_to || "?"}`;
  if (!st.active_option || st.active_option === "off") return "off (GPU released)";
  const state = st.model_states?.[st.active_model]?.state || "Unknown";
  return `${st.active_option} -> ${st.active_model} (${state})`;
}

function modeSummary(st) {
  const states = st.model_states || {};
  const options = st.options || {};
  const lines = [`${st.name} (alias ${st.alias}): ${activeLabel(st)}`];
  for (const opt of Object.keys(options).sort()) {
    const model = options[opt];
    const ms = states[model] || {};
    const isActive = opt === st.active_option;
    const mark = isActive ? "●" : "○";
    const extra = [];
    if (ms.state) extra.push(ms.state);
    if (ms.in_flight) extra.push(`in_flight ${ms.in_flight}`);
    if (ms.gpu) extra.push(`gpu ${ms.gpu}`);
    lines.push(`  ${mark} ${opt.padEnd(10)} ${model}${extra.length ? " — " + extra.join(", ") : ""}`);
  }
  const offMark = st.active_option === "off" ? "●" : "○";
  lines.push(`  ${offMark} ${"off".padEnd(10)} release GPU (returns 503 until switched on)`);
  return lines.join("\n");
}

function confirmDetails(mode, option, st) {
  if (option === "off") {
    return {
      title: `Release ${mode} GPU (set off)?`,
      body:
        `This evicts ${st?.active_option || "the active model"}${st?.active_model ? ` (${st.active_model})` : ""} ` +
        `and returns 503 for ${st?.alias || mode} until switched back on. Requests in flight are refused, not interrupted.`,
    };
  }
  const targetModel = st?.options?.[option] || option;
  return {
    title: `Switch ${mode} to ${option}?`,
    body:
      `This evicts ${st?.active_option || "the current model"}${st?.active_model ? ` (${st.active_model})` : ""} ` +
      `and cold-loads ${option} (${targetModel}). Requests in flight are refused, not interrupted.`,
  };
}

export default function vramschedModeExtension(pi) {
  pi.registerTool({
    name: "vramsched_mode",
    label: "vramsched mode",
    description:
      "Inspect or switch a vramsched model mode (e.g. the A4500 qwen/glimmer/off switch). Omit option to read status; " +
      "pass option ('qwen', 'glimmer', or 'off') to request a switch, which always prompts the user for confirmation " +
      "because it evicts the other option's model and cold-loads the selected one (seconds to ~2 min). " +
      "Do not switch repeatedly or per request.",
    parameters: {
      type: "object",
      properties: {
        mode: { type: "string", description: "Mode name (default a4500, or $VRAMSCHED_MODE)" },
        option: {
          type: "string",
          description: "Option to switch to (e.g. qwen, glimmer, off). Omit to inspect status.",
        },
      },
      additionalProperties: false,
    },
    async execute(_id, params, signal, _onUpdate, ctx) {
      const mode = String(params?.mode || defaultMode()).trim() || defaultMode();
      const option = String(params?.option || "").trim();
      if (!option) {
        const st = await getMode(mode, signal);
        return { content: [{ type: "text", text: modeSummary(st) }], details: { mode, status: st } };
      }
      // Guard GPU eviction behind interactive confirmation; never let an unattended agent thrash the card.
      if (!ctx?.hasUI || !ctx?.ui?.confirm) {
        return {
          content: [
            {
              type: "text",
              text: `Refused to switch ${mode} to ${option} without interactive confirmation. Ask the user to run /a4500 ${option}.`,
            },
          ],
          details: { mode, option, refused: true },
        };
      }
      const cur = await getMode(mode, signal);
      const { title, body } = confirmDetails(mode, option, cur);
      const ok = await ctx.ui.confirm(title, body);
      if (!ok) {
        return {
          content: [{ type: "text", text: `Cancelled switching ${mode} to ${option}.` }],
          details: { mode, option, cancelled: true },
        };
      }
      const st = await switchMode(mode, option, signal);
      try {
        ctx?.ui?.setStatus?.("vramsched-mode", `${mode}: ${st.active_option}`);
      } catch {
        // best-effort
      }
      return {
        content: [{ type: "text", text: `Switched ${mode} to ${st.active_option}.\n${modeSummary(st)}` }],
        details: { mode, option: st.active_option, status: st },
      };
    },
  });

  pi.registerCommand("a4500", {
    description: "Toggle the A4500 mode via vramsched: picker, /a4500 <option|off>, /a4500 status, or /a4500 list",
    getArgumentCompletions: (prefix) => {
      const p = String(prefix || "");
      const items = [
        ...cachedOptions.map((opt) => ({ value: opt, label: `${opt} — switch mode to ${opt}` })),
        { value: "off", label: "off — unload GPU and pause mode" },
        { value: "status", label: "status — show active option and live model states" },
        { value: "list", label: "list — list all configured vramsched modes" },
      ];
      const hits = items.filter((i) => i.value.startsWith(p));
      return hits.length ? hits : null;
    },
    handler: async (args, ctx) => {
      const mode = defaultMode();
      const arg = String(args || "").trim();
      const notify = (text, kind = "info") => {
        if (ctx?.ui?.notify) ctx.ui.notify(text, kind);
        else if (pi?.sendMessage) {
          pi.sendMessage({ customType: "a4500-mode", content: text, display: true }, { triggerTurn: false });
        }
      };
      const setFooter = (st) => {
        try {
          if (!st) return;
          const label = st.active_option === "off" ? `${st.name}: off` : `${st.name}: ${st.active_option}`;
          ctx?.ui?.setStatus?.("vramsched-mode", label);
        } catch {
          // footer status is best-effort
        }
      };

      try {
        if (arg === "list") {
          const res = await listModes();
          const data = Array.isArray(res?.data) ? res.data : [];
          if (!data.length) return notify("no modes configured on vramsched", "info");
          return notify(data.map((m) => modeSummary(m)).join("\n\n"), "info");
        }

        const st = await getMode(mode);
        setFooter(st);

        if (arg === "status") {
          return notify(modeSummary(st), "info");
        }

        const opts = Object.keys(st.options || {}).sort();
        let option = arg;
        if (!option) {
          if (!ctx?.hasUI || !ctx?.ui?.select) {
            return notify(`${modeSummary(st)}\n\nswitch with /a4500 <option|off>`, "info");
          }
          const choices = [...opts, "off"];
          const labels = choices.map((opt) => {
            if (opt === "off") {
              const mark = st.active_option === "off" ? "●" : "○";
              return `${mark} ${"off".padEnd(10)} release GPU (returns 503 until switched on)${st.active_option === "off" ? "  (active)" : ""}`;
            }
            const model = st.options[opt];
            const ms = st.model_states?.[model] || {};
            const mark = opt === st.active_option ? "●" : "○";
            const state = ms.state || "Unknown";
            const badge = opt === st.active_option ? (state === "Active" ? "  (active, loaded)" : `  (active, ${state})`) : "";
            return `${mark} ${opt.padEnd(10)} ${model} — ${state}${badge}`;
          });
          const title = `${st.name} mode — ${activeLabel(st)} · enter switches, esc cancels`;
          const picked = await ctx.ui.select(title, labels);
          if (!picked) return;
          option = choices[labels.indexOf(picked)] || "";
          if (!option) return;
        }

        if (option !== "off" && !opts.includes(option)) {
          return notify(`unknown option '${option}' — have: ${[...opts, "off"].join(", ")}, status, list`, "error");
        }
        if (option === "off" && st.active_option === "off") {
          return notify(`${mode} is already off`, "info");
        }
        if (option !== "off" && option === st.active_option && st.model_states?.[st.options[option]]?.state === "Active") {
          return notify(`${option} is already the active loaded option`, "info");
        }

        if (ctx?.hasUI && ctx?.ui?.confirm) {
          const { title, body } = confirmDetails(mode, option, st);
          const ok = await ctx.ui.confirm(title, body);
          if (!ok) return notify("cancelled", "info");
        }

        notify(
          option === "off"
            ? `releasing ${mode} GPU…`
            : `switching ${mode} to ${option}… (evicts the other model; cold load can take seconds to ~2 min)`,
          "info",
        );
        const st2 = await switchMode(mode, option);
        setFooter(st2);
        notify(modeSummary(st2), "info");
      } catch (err) {
        notify(`a4500: ${err.message}`, "error");
      }
    },
  });
}
