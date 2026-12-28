"""
title: vramsched mode commands
author: bismigel
description: Handle /a4500 and /xtx mode status and switch commands for vramsched.
version: 1.0.0
required_open_webui_version: 0.14.0
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
import urllib.error
import urllib.request
from typing import Any

from pydantic import BaseModel, Field

COMMAND_RE = re.compile(r"^\s*/(a4500|xtx)(?:\s+(.*?))?\s*$", re.IGNORECASE | re.DOTALL)


class ModeCommandError(Exception):
    pass


def _message_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for part in content:
            if isinstance(part, dict) and isinstance(part.get("text"), str):
                parts.append(part["text"])
            elif isinstance(part, str):
                parts.append(part)
        return "".join(parts)
    return ""


def _last_user_text(body: dict) -> str:
    for msg in reversed(body.get("messages") or []):
        if msg.get("role") == "user":
            return _message_text(msg.get("content")).strip()
    return ""


def _parse_error(raw: bytes, code: int) -> str:
    text = raw.decode("utf-8", errors="replace").strip()
    try:
        payload = json.loads(text)
    except Exception:
        return text or f"HTTP {code}"
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict) and err.get("message"):
            return str(err["message"])
        if isinstance(err, str) and err:
            return err
        if payload.get("detail"):
            return str(payload["detail"])
    return text or f"HTTP {code}"


def _request_sync(
    base_url: str,
    path: str,
    token: str,
    *,
    method: str = "GET",
    payload: dict | None = None,
    timeout: float = 30.0,
) -> dict:
    if not base_url:
        raise ModeCommandError("vramsched URL is not configured")
    url = base_url.rstrip("/") + path
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise ModeCommandError(_parse_error(exc.read(), exc.code)) from exc
    except urllib.error.URLError as exc:
        raise ModeCommandError(f"cannot reach {base_url}: {exc.reason}") from exc
    except TimeoutError as exc:
        raise ModeCommandError(f"timed out after {timeout:.0f}s talking to {base_url}") from exc
    if not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except Exception as exc:
        raise ModeCommandError(f"invalid JSON from vramsched: {exc}") from exc
    return decoded if isinstance(decoded, dict) else {}


async def _request(base_url: str, path: str, token: str, **kwargs) -> dict:
    return await asyncio.to_thread(_request_sync, base_url, path, token, **kwargs)


def _format_status(mode: str, data: dict, heading: str | None = None) -> str:
    alias = data.get("alias") or f"local-{mode}"
    active_option = data.get("active_option") or "?"
    active_model = data.get("active_model") or "-"
    switching = bool(data.get("switching"))
    lines = []
    if heading:
        lines.append(heading)
        lines.append("")
    lines.append(f"**vramsched mode `{mode}`** (alias `{alias}`)")
    lines.append(f"- active: `{active_option}` → `{active_model}`")
    if "keep_warm" in data:
        lines.append(f"- keep_warm: {'yes' if data.get('keep_warm') else 'no'}")
    if switching:
        phase = data.get("switching_phase") or "switching"
        elapsed = data.get("switching_elapsed_seconds")
        eta = data.get("eta_seconds")
        text = f"- switching to `{data.get('switching_to') or '?'}` (phase `{phase}`"
        if elapsed is not None:
            text += f", elapsed {float(elapsed):.1f}s"
        if eta is not None:
            text += f", eta ~{float(eta):.0f}s"
        text += ")"
        lines.append(text)
    states = data.get("model_states") or {}
    options = data.get("options") or {}
    if options:
        lines.append("- options:")
        for opt in sorted(options):
            model = options[opt]
            st = states.get(model) or {}
            state = st.get("state") or "unknown"
            extra = []
            if st.get("in_flight"):
                extra.append(f"in_flight={st['in_flight']}")
            if st.get("gpu"):
                extra.append(f"gpu={st['gpu']}")
            suffix = f" ({', '.join(extra)})" if extra else ""
            active = " ← active" if opt == active_option else ""
            lines.append(f"  - `{opt}` → `{model}` — {state}{suffix}{active}")
    return "\n".join(lines)


class Pipe:
    class Valves(BaseModel):
        A4500_URL: str = Field(
            default_factory=lambda: os.getenv(
                "VRAMSCHED_A4500_URL", "http://vramsched.inference.svc.cluster.local:8080"
            ),
            description="Base URL of the A4500 vramsched API",
        )
        A4500_TOKEN: str = Field(
            default_factory=lambda: os.getenv("VRAMSCHED_A4500_ADMIN_TOKEN", ""),
            description="Admin bearer token for the A4500 vramsched API",
        )
        XTX_URL: str = Field(
            default_factory=lambda: os.getenv("VRAMSCHED_XTX_URL", "http://192.168.10.86:8000"),
            description="Base URL of the XTX vramsched API",
        )
        XTX_TOKEN: str = Field(
            default_factory=lambda: os.getenv("VRAMSCHED_XTX_ADMIN_TOKEN", ""),
            description="Admin bearer token for the XTX vramsched API",
        )
        SWITCH_TIMEOUT_SECONDS: float = Field(
            default=420.0,
            description="Timeout for a mode switch (eviction + model load)",
        )

    def __init__(self):
        self.valves = self.Valves()

    def _target(self, command: str) -> tuple[str, str, str]:
        command = command.lower()
        if command == "a4500":
            return "a4500", self.valves.A4500_URL, self.valves.A4500_TOKEN
        return "xtx", self.valves.XTX_URL, self.valves.XTX_TOKEN

    async def pipe(self, body: dict, __event_emitter__=None, __user__=None):
        text = _last_user_text(body)
        match = COMMAND_RE.match(text)
        if not match:
            return (
                "Use `/a4500 [qwen|glimmer|off|status]` or "
                "`/xtx [qwen|glimmer|off|status]` to inspect or switch a vramsched mode."
            )

        command = match.group(1).lower()
        args = (match.group(2) or "").strip()
        mode, base_url, token = self._target(command)

        try:
            if not args or args.lower() == "status":
                data = await _request(base_url, f"/api/v1/modes/{mode}", token)
                return _format_status(mode, data)

            arg = args.split()[0].lower()
            status = await _request(base_url, f"/api/v1/modes/{mode}", token)
            options = {str(k).lower(): k for k in (status.get("options") or {})}

            if arg == "off":
                option = "off"
            elif arg in options:
                option = options[arg]
            else:
                model_match = next(
                    (opt for opt, model in (status.get("options") or {}).items() if str(model).lower() == arg),
                    None,
                )
                if model_match is None:
                    choices = ", ".join(sorted([*options.keys(), "off", "status"]))
                    return (
                        f"Unknown option `{arg}` for mode `{mode}`. "
                        f"Available: {choices}.\n\n" + _format_status(mode, status)
                    )
                option = model_match

            started = time.monotonic()
            data = await _request(
                base_url,
                f"/api/v1/modes/{mode}",
                token,
                method="POST",
                payload={"option": option},
                timeout=self.valves.SWITCH_TIMEOUT_SECONDS,
            )
            elapsed = time.monotonic() - started
            if option == "off":
                heading = f"✅ Mode `{mode}` is now **off** (GPU released) in {elapsed:.1f}s."
            else:
                heading = (
                    f"✅ Switched mode `{mode}` to `{data.get('active_option') or option}` "
                    f"(`{data.get('active_model') or '?'}`) in {elapsed:.1f}s."
                )
            return heading + "\n\n" + _format_status(mode, data)
        except ModeCommandError as exc:
            return f"⚠️ vramsched `{mode}` error: {exc}"
