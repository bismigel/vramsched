"""
title: vramsched slash command router
author: bismigel
description: Routes /a4500 and /xtx chat messages to the vramsched command pipe.
version: 1.0.0
required_open_webui_version: 0.14.0
"""

from __future__ import annotations

import re
from typing import Any

from pydantic import BaseModel, Field

COMMAND_RE = re.compile(r"^\s*/(a4500|xtx)(?:\s+.*)?$", re.IGNORECASE | re.DOTALL)


def _message_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            part["text"]
            if isinstance(part, dict) and isinstance(part.get("text"), str)
            else part if isinstance(part, str) else ""
            for part in content
        )
    return ""


class Filter:
    class Valves(BaseModel):
        PIPE_MODEL: str = Field(
            default="vramsched_cmd",
            description="Function id of the vramsched command pipe that answers slash commands",
        )

    def __init__(self):
        self.valves = self.Valves()

    async def inlet(self, body: dict, __user__=None):
        messages = body.get("messages") or []
        for message in reversed(messages):
            if message.get("role") != "user":
                continue
            text = _message_text(message.get("content"))
            if text and COMMAND_RE.match(text):
                body["model"] = self.valves.PIPE_MODEL or "vramsched_cmd"
                # A command is not a model prompt: keep the command turn lean.
                metadata = body.setdefault("metadata", {})
                if isinstance(metadata, dict):
                    metadata["vramsched_command"] = True
            break
        return body
