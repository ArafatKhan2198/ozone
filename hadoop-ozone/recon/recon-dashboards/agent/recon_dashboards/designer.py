# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Callable

from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from recon_dashboards.config import Settings

_PROMPTS = Path(__file__).parent / "prompts"
_CODE_BLOCK = re.compile(r"```(?:js|javascript)?\s*([\s\S]*?)```", re.IGNORECASE)


def _load(name: str) -> str:
    return (_PROMPTS / name).read_text(encoding="utf-8")


def extract_program(text: str) -> str | None:
    blocks = _CODE_BLOCK.findall(text)
    if not blocks:
        return None
    return blocks[-1].strip()


def build_designer_prompt(dossier: dict[str, Any], repair: list[dict[str, str]] | None = None, last_program: str = "") -> str:
    parts = [_load("designer.md"), _load("sdk_reference.md")]
    parts.append("## Example programs\n" + (_PROMPTS / "example_read_path.js").read_text(encoding="utf-8"))
    parts.append((_PROMPTS / "example_scm_overview.js").read_text(encoding="utf-8"))
    parts.append("## Dossier (JSON)\n```json\n" + json.dumps(dossier, indent=2) + "\n```")
    if repair:
        parts.append("## Repair\nFix only these validator problems:\n" + json.dumps(repair, indent=2))
        if last_program:
            parts.append("## Previous program\n```js\n" + last_program + "\n```")
    return "\n\n".join(parts)


def make_llm(settings: Settings) -> ChatOpenAI | None:
    if not settings.gateway_api_key:
        return None
    return ChatOpenAI(
        model=settings.agent_model,
        api_key=settings.gateway_api_key,
        base_url=settings.gateway_base_url,
        temperature=0,
    )


def run_designer(
    dossier: dict[str, Any],
    settings: Settings,
    *,
    llm_call: Callable[[str], tuple[str, int]] | None = None,
    repair: list[dict[str, str]] | None = None,
    last_program: str = "",
) -> tuple[str | None, int]:
    prompt = build_designer_prompt(dossier, repair, last_program)
    if llm_call:
        text, tokens = llm_call(prompt)
    else:
        llm = make_llm(settings)
        if llm is None:
            raise RuntimeError("no LLM configured")
        messages = [
            SystemMessage(content="You output one JavaScript dashboard program only."),
            HumanMessage(content=prompt),
        ]
        resp = llm.invoke(messages)
        text = str(resp.content)
        tokens = getattr(resp, "usage_metadata", {}) or {}
        tokens = int(tokens.get("total_tokens", 0) if isinstance(tokens, dict) else 0)
    dossier["tokens"]["designer"] = dossier["tokens"].get("designer", 0) + tokens
    return extract_program(text), tokens