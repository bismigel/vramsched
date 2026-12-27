// vramsched-mode: toggle vramsched model modes (e.g. /a4500 and /xtx) from inside pi.
//
//   /a4500                 picker: active option and live engine state shown, enter switches, esc cancels
//   /a4500 status          show active option/model and live state of each option
//   /a4500 list            list all configured vramsched modes on that scheduler
//   /a4500 glimmer         switch directly (with confirmation; evicts the other model and wakes this one)
//   /a4500 off             unload the GPU and put the mode in off state (with confirmation)
//   /xtx [option|status|list|off]   same controls for the RX 7900 XTX scheduler (targets.xtx in pi.json)
//
// Also registers a `vramsched_mode` tool so the agent can inspect mode status, or request a switch
// (which ALWAYS requires interactive confirmation via ctx.ui.confirm and refuses headless switches).
//
// Configuration:
//   VRAMSCHED_URL            default scheduler base URL (fallback: 127.0.0.1:18082, 127.0.0.1:8080, in-cluster Service)
//   VRAMSCHED_ADMIN_TOKEN    default admin bearer token (if vramsched auth is enabled)
//   VRAMSCHED_MODE           default mode name (default "a4500")
//   VRAMSCHED_<NAME>_URL     per-target URL override (e.g. VRAMSCHED_XTX_URL)
//   VRAMSCHED_<NAME>_ADMIN_TOKEN  per-target admin token override (e.g. VRAMSCHED_XTX_ADMIN_TOKEN)
//   VRAMSCHED_PI_CONFIG      optional JSON file, mode 0600 (default ~/.config/vramsched/pi.json); use
//                            targets.<name>.token for a stored token, or targets.<name>.token_env to name
//                            an exported env var (VRAMSCHED_<NAME>_ADMIN_TOKEN takes precedence):
//     {
//       "url": "...", "token_env": "...", "token": "...", "mode": "a4500",
//       "targets": {
//         "a4500": { "url": "http://127.0.0.1:30882", "token": "...", "mode": "a4500" },
//         "xtx":   { "url": "http://192.168.10.86:8000", "token": "...", "mode": "xtx" }
//       }
//     }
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
const BUILTIN_TARGETS = ["a4500", "xtx"];

// Best-effort per-target cache of known option names for tab completion (populated on first status fetch).
const cachedOptionsByTarget = {
  a4500: ["qwen", "glimmer"],
  xtx: ["qwen", "glimmer"],
};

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

function envPrefix(targetName) {
  return String(targetName || "")
    .toUpperCase()
    .replace(/[^A-Z0-9]+/g, "_");
}

function defaultMode() {
  const cfg = loadConfig();
  return String(process.env.VRAMSCHED_MODE || cfg.mode || "a4500").trim() || "a4500";
}

function resolveTarget(targetName) {
  const cfg = loadConfig();
  const defMode = String(process.env.VRAMSCHED_MODE || cfg.mode || "a4500").trim() || "a4500";
  const key = String(targetName || defMode).trim() || defMode;
  const targets = cfg.targets && typeof cfg.targets === "object" ? cfg.targets : {};
  const entry = targets[key] && typeof targets[key] === "object" ? targets[key] : null;
  const isDefault = key === defMode;

  const prefix = envPrefix(key);
  const envUrl = process.env[`VRAMSCHED_${prefix}_URL`] || (isDefault ? process.env.VRAMSCHED_URL : "");
  const envTok = process.env[`VRAMSCHED_${prefix}_ADMIN_TOKEN`] || (isDefault ? process.env.VRAMSCHED_ADMIN_TOKEN : "");

  const urls = [];
  if (envUrl && String(envUrl).trim()) {
    urls.push(String(envUrl).trim());
  } else if (entry?.url) {
    urls.push(String(entry.url).trim());
  } else if (isDefault && cfg.url) {
    urls.push(String(cfg.url).trim());
  } else if (isDefault) {
    urls.push(...DEFAULT_URLS);
  }

  let token = "";
  if (envTok) {
    token = String(envTok);
  } else if (entry?.token_env && process.env[entry.token_env]) {
    token = String(process.env[entry.token_env]);
  } else if (entry?.token) {
    token = String(entry.token);
  } else if (isDefault && cfg.token_env && process.env[cfg.token_env]) {
    token = String(process.env[cfg.token_env]);
  } else if (isDefault && cfg.token) {
    token = String(cfg.token);
  }

  const mode = String(entry?.mode || key).trim() || key;
  return { name: key, mode, urls: urls.filter(Boolean), token };
}

function configuredCommandNames() {
  const cfg = loadConfig();
  const seen = new Set(BUILTIN_TARGETS);
  const def = defaultMode();
  if (def) seen.add(def);
  if (cfg.targets && typeof cfg.targets === "object") {
    for (const k of Object.keys(cfg.targets)) {
      const clean = String(k || "").trim();
      if (clean) seen.add(clean);
    }
  }
  return [...seen];
}

async function request(target, pathname, { method = "GET", body, signal, timeoutMs = STATUS_TIMEOUT_MS } = {}) {
  const bases = target.urls;
  if (!bases.length) {
    throw new Error(
      `no URL configured for target '${target.name}'. Set targets.${target.name}.url in ${configPath()} ` +
        `or VRAMSCHED_${envPrefix(target.name)}_URL.`,
    );
  }
  const token = target.token;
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
      const hint =
        res.status === 401
          ? ` (set targets.${target.name}.token in ${configPath()} or VRAMSCHED_${envPrefix(target.name)}_ADMIN_TOKEN)`
          : "";
      const err = new Error(`vramsched HTTP ${res.status}: ${msg}${hint}`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }
  const why = lastErr?.message || String(lastErr || "unreachable");
  throw new Error(
    `vramsched (${target.name}) unreachable (tried ${bases.join(", ")}): ${why}. ` +
      `Set targets.${target.name}.url in ${configPath()} or VRAMSCHED_${envPrefix(target.name)}_URL.`,
  );
}

async function listModes(target, signal) {
  return request(target, "/api/v1/modes", { signal, timeoutMs: STATUS_TIMEOUT_MS });
}

async function getMode(target, signal) {
  const st = await request(target, `/api/v1/modes/${encodeURIComponent(target.mode)}`, {
    signal,
    timeoutMs: STATUS_TIMEOUT_MS,
  });
  const opts = Object.keys(st?.options || {}).sort();
  if (opts.length > 0) cachedOptionsByTarget[target.name] = opts;
  return st;
}

function switchMode(target, option, signal) {
  return request(target, `/api/v1/modes/${encodeURIComponent(target.mode)}`, {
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
      "Inspect or switch a vramsched model mode (e.g. a4500 or xtx qwen/glimmer/off switch). Omit option to read status; " +
      "pass option ('qwen', 'glimmer', or 'off') to request a switch, which always prompts the user for confirmation " +
      "because it evicts the other option's model and cold-loads the selected one (seconds to ~2 min). " +
      "Do not switch repeatedly or per request.",
    parameters: {
      type: "object",
      properties: {
        mode: { type: "string", description: "Target/mode name (e.g. a4500, xtx; default a4500 or $VRAMSCHED_MODE)" },
        option: {
          type: "string",
          description: "Option to switch to (e.g. qwen, glimmer, off). Omit to inspect status.",
        },
      },
      additionalProperties: false,
    },
    async execute(_id, params, signal, _onUpdate, ctx) {
      const target = resolveTarget(params?.mode);
      const mode = target.mode;
      const option = String(params?.option || "").trim();
      if (!option) {
        const st = await getMode(target, signal);
        return { content: [{ type: "text", text: modeSummary(st) }], details: { target: target.name, mode, status: st } };
      }
      // Guard GPU eviction behind interactive confirmation; never let an unattended agent thrash the card.
      if (!ctx?.hasUI || !ctx?.ui?.confirm) {
        return {
          content: [
            {
              type: "text",
              text: `Refused to switch ${mode} to ${option} without interactive confirmation. Ask the user to run /${target.name} ${option}.`,
            },
          ],
          details: { target: target.name, mode, option, refused: true },
        };
      }
      const cur = await getMode(target, signal);
      const { title, body } = confirmDetails(mode, option, cur);
      const ok = await ctx.ui.confirm(title, body);
      if (!ok) {
        return {
          content: [{ type: "text", text: `Cancelled switching ${mode} to ${option}.` }],
          details: { target: target.name, mode, option, cancelled: true },
        };
      }
      const st = await switchMode(target, option, signal);
      try {
        ctx?.ui?.setStatus?.(`vramsched-mode-${target.name}`, `${mode}: ${st.active_option}`);
      } catch {
        // best-effort
      }
      return {
        content: [{ type: "text", text: `Switched ${mode} to ${st.active_option}.\n${modeSummary(st)}` }],
        details: { target: target.name, mode, option: st.active_option, status: st },
      };
    },
  });

  function registerModeCommand(commandName) {
    pi.registerCommand(commandName, {
      description: `Toggle the ${commandName.toUpperCase()} mode via vramsched: picker, /${commandName} <option|off>, /${commandName} status, or /${commandName} list`,
      getArgumentCompletions: (prefix) => {
        const p = String(prefix || "");
        const known = cachedOptionsByTarget[commandName] || ["qwen", "glimmer"];
        const items = [
          ...known.map((opt) => ({ value: opt, label: `${opt} — switch ${commandName} to ${opt}` })),
          { value: "off", label: "off — unload GPU and pause mode" },
          { value: "status", label: "status — show active option and live model states" },
          { value: "list", label: "list — list all configured vramsched modes" },
        ];
        const hits = items.filter((i) => i.value.startsWith(p));
        return hits.length ? hits : null;
      },
      handler: async (args, ctx) => {
        const target = resolveTarget(commandName);
        const mode = target.mode;
        const arg = String(args || "").trim();
        const notify = (text, kind = "info") => {
          if (ctx?.ui?.notify) ctx.ui.notify(text, kind);
          else if (pi?.sendMessage) {
            pi.sendMessage({ customType: `${commandName}-mode`, content: text, display: true }, { triggerTurn: false });
          }
        };
        const setFooter = (st) => {
          try {
            if (!st) return;
            const label = st.active_option === "off" ? `${st.name}: off` : `${st.name}: ${st.active_option}`;
            ctx?.ui?.setStatus?.(`vramsched-mode-${commandName}`, label);
          } catch {
            // footer status is best-effort
          }
        };

        try {
          if (arg === "list") {
            const res = await listModes(target);
            const data = Array.isArray(res?.data) ? res.data : [];
            if (!data.length) return notify(`no modes configured on ${commandName} vramsched`, "info");
            return notify(data.map((m) => modeSummary(m)).join("\n\n"), "info");
          }

          const st = await getMode(target);
          setFooter(st);

          if (arg === "status") {
            return notify(modeSummary(st), "info");
          }

          const opts = Object.keys(st.options || {}).sort();
          let option = arg;
          if (!option) {
            if (!ctx?.hasUI || !ctx?.ui?.select) {
              return notify(`${modeSummary(st)}\n\nswitch with /${commandName} <option|off>`, "info");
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
          const st2 = await switchMode(target, option);
          setFooter(st2);
          notify(modeSummary(st2), "info");
        } catch (err) {
          notify(`${commandName}: ${err.message}`, "error");
        }
      },
    });
  }

  for (const cmdName of configuredCommandNames()) {
    registerModeCommand(cmdName);
  }
}
