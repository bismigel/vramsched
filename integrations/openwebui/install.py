#!/usr/bin/env python3
"""Install the vramsched /a4500 and /xtx commands into a running Open WebUI.

Usage:
  OPENWEBUI_URL=http://127.0.0.1:8080 \
  OPENWEBUI_API_KEY=sk-... \
  VRAMSCHED_A4500_TOKEN=... VRAMSCHED_XTX_TOKEN=... \
  python3 install.py

The API key must belong to an Open WebUI admin (added in Settings > Account >
API Keys). The command scripts can be updated in place by running this again.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE = os.getenv("OPENWEBUI_URL", "http://127.0.0.1:8080").rstrip("/")
API_KEY = os.getenv("OPENWEBUI_API_KEY", "").strip()

FUNCTIONS = [
    {
        "id": "vramsched_cmd",
        "name": "vramsched mode commands",
        "file": "vramsched_cmd.py",
        "active": True,
        "global": False,
        "valves": {
            "A4500_URL": os.getenv(
                "VRAMSCHED_A4500_URL",
                "http://vramsched.inference.svc.cluster.local:8080",
            ),
            "A4500_TOKEN": os.getenv("VRAMSCHED_A4500_ADMIN_TOKEN", ""),
            "XTX_URL": os.getenv("VRAMSCHED_XTX_URL", "http://192.168.10.86:8000"),
            "XTX_TOKEN": os.getenv("VRAMSCHED_XTX_ADMIN_TOKEN", ""),
            "SWITCH_TIMEOUT_SECONDS": 420,
        },
    },
    {
        "id": "vramsched_commands_filter",
        "name": "vramsched slash command router",
        "file": "vramsched_commands_filter.py",
        "active": True,
        "global": True,
        "valves": {"PIPE_MODEL": "vramsched_cmd"},
    },
]

PROMPTS = [
    {
        "command": "/a4500",
        "name": "A4500 mode switch/status",
        "content": '/a4500 {{option | select:options=["qwen","glimmer","status","off"],default="status"}}',
    },
    {
        "command": "/xtx",
        "name": "XTX mode switch/status",
        "content": '/xtx {{option | select:options=["qwen","glimmer","status","off"],default="status"}}',
    },
]


def request(method: str, path: str, payload: dict | None = None) -> object:
    data = None
    headers = {"Accept": "application/json"}
    if API_KEY:
        headers["Authorization"] = "Bearer " + API_KEY
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {raw}") from exc


def install_function(spec: dict) -> None:
    content = (HERE / spec["file"]).read_text()
    existing = {f["id"]: f for f in request("GET", "/api/v1/functions/")}
    if spec["id"] in existing:
        request(
            "POST",
            f"/api/v1/functions/id/{spec['id']}/update",
            {
                "id": spec["id"],
                "name": spec["name"],
                "content": content,
                "meta": existing[spec["id"]].get("meta") or {"description": spec["name"]},
            },
        )
    else:
        request(
            "POST",
            "/api/v1/functions/create",
            {
                "id": spec["id"],
                "name": spec["name"],
                "content": content,
                "meta": {"description": spec["name"]},
            },
        )
    # Set valves (tokens/URLs) through the API so Open WebUI encrypts them.
    if spec.get("valves"):
        request("POST", f"/api/v1/functions/id/{spec['id']}/valves/update", spec["valves"])
    request("POST", f"/api/v1/functions/id/{spec['id']}/toggle", {})
    if spec.get("global"):
        request("POST", f"/api/v1/functions/id/{spec['id']}/toggle/global", {})


def install_prompts() -> None:
    existing = {p.get("command"): p for p in request("GET", "/api/v1/prompts/")}
    for spec in PROMPTS:
        if spec["command"] in existing:
            pid = existing[spec["command"]]["id"]
            request(
                "POST",
                f"/api/v1/prompts/id/{pid}/update",
                {
                    "command": spec["command"],
                    "name": spec["name"],
                    "content": spec["content"],
                },
            )
        else:
            request("POST", "/api/v1/prompts/create", spec)


def main() -> int:
    if not API_KEY:
        print("OPENWEBUI_API_KEY is required", file=sys.stderr)
        return 2
    for spec in FUNCTIONS:
        install_function(spec)
        print(f"installed function {spec['id']}")
    install_prompts()
    for spec in PROMPTS:
        print(f"installed prompt {spec['command']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
