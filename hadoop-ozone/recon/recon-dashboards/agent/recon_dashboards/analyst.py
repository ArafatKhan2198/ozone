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
from typing import Any, Callable

from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage
from pydantic import BaseModel, Field
from langchain_openai import ChatOpenAI

from recon_dashboards.bundle import Bundle
from recon_dashboards.config import Settings
from recon_dashboards.designer import _load
from recon_dashboards.dossier import AnalystFindings
from recon_dashboards.prom import Prom
from recon_dashboards.sandbox import run_analyst_eval
from recon_dashboards.tools import ToolContext

class ReadPage(BaseModel):
    """Read one page of the Ozone metrics bundle (bundle-relative path, for example topics/datanode-read-path.md)."""

    path: str


class Eval(BaseModel):
    """Run one JavaScript program (Code Mode). It can call tools.list_metrics(regex), tools.label_values(metric, label),
    tools.probe(expr, rangeSeconds), tools.page_for_metric(name), tools.read_page(path). End the program with
    `return <value>`; the value comes back to you. Check many metrics and test queries in ONE program."""

    code: str


class Finish(BaseModel):
    """End the investigation with your findings."""

    findings: AnalystFindings


_EVAL_BLOCK = re.compile(r"```(?:js|javascript)?\s*([\s\S]*?)```", re.IGNORECASE)


def run_analyst(
    request: str,
    dossier: dict[str, Any],
    prom: Prom,
    bundle: Bundle,
    settings: Settings,
    *,
    on_event: Callable[[str], None] | None = None,
    llm_turn: Callable[[list[dict[str, str]]], tuple[str, int]] | None = None,
) -> AnalystFindings:
    """Analyst step: quickjs_rs Code Mode eval loop (tools.* in JS).

    We use quickjs_rs + ctx.register instead of langchain-quickjs CodeInterpreterMiddleware
    (see PHASE_3_AGENT.md section 15) because quickjs 0.4.x pulls deepagents and breaks pinning.
    """
    ctx = ToolContext(
        prom,
        bundle,
        dossier,
        on_page_read=lambda p: on_event and on_event(f"reading {p}"),
        page_read_limit=settings.analyst_max_pages,
        tool_call_limit=settings.analyst_max_tool_calls,
    )
    bootstrap = bundle.analyst_bootstrap_text()
    system = _load("analyst.md")
    messages = [
        {"role": "system", "content": system},
        {
            "role": "user",
            "content": f"Request: {request}\n\n## Bundle reference\n{bootstrap}",
        },
    ]
    tokens = 0
    eval_used = 0
    if not llm_turn:
        return _run_loop(system, messages[1]["content"], ctx, dossier, settings, on_event)
    if llm_turn:
        reply, tokens = llm_turn(messages)
    else:
        llm = None
        if settings.gateway_api_key:
            llm = ChatOpenAI(
                model=settings.agent_model,
                api_key=settings.gateway_api_key,
                base_url=settings.gateway_base_url,
                temperature=0,
            )
        if llm is None:
            raise RuntimeError("analyst requires LLM or llm_turn inject")
        lc_messages = [SystemMessage(content=system), HumanMessage(content=messages[1]["content"])]
        resp = llm.invoke(lc_messages)
        reply = str(resp.content)
        meta = getattr(resp, "usage_metadata", {}) or {}
        tokens = int(meta.get("total_tokens", 0) if isinstance(meta, dict) else 0)
    dossier["tokens"]["analyst"] = dossier["tokens"].get("analyst", 0) + tokens

    if "finish(" in reply or '"interpretation"' in reply:
        return _try_finish_from_text(reply, ctx)

    for block in _EVAL_BLOCK.findall(reply):
        if eval_used >= settings.analyst_max_eval:
            dossier["limits_hit"].append("eval")
            break
        eval_used += 1
        if on_event:
            on_event("running metric checks")
        run_analyst_eval(block, ctx.eval_tools_dict(), timeout_s=settings.program_timeout_s)
        ctx.eval_count[0] += 1

    follow_up = messages + [{"role": "assistant", "content": reply}]
    follow_up.append(
        {
            "role": "user",
            "content": "Call finish(...) now with your findings JSON object as the argument.",
        }
    )
    if llm_turn:
        reply2, t2 = llm_turn(follow_up)
    else:
        resp2 = llm.invoke(
            [SystemMessage(content=system)]
            + [HumanMessage(content=m["content"]) for m in follow_up if m["role"] != "system"]
        )
        reply2 = str(resp2.content)
        meta2 = getattr(resp2, "usage_metadata", {}) or {}
        t2 = int(meta2.get("total_tokens", 0) if isinstance(meta2, dict) else 0)
    dossier["tokens"]["analyst"] += t2
    return _try_finish_from_text(reply2, ctx)


def _try_finish_from_text(text: str, ctx: ToolContext) -> AnalystFindings:
    m = re.search(r"finish\s*\(\s*(\{[\s\S]*\})\s*\)", text)
    if m:
        data = json.loads(m.group(1))
        ctx.finish(data)
        if ctx.finished:
            return ctx.finished
    m2 = re.search(r"```json\s*([\s\S]*?)```", text)
    if m2:
        data = json.loads(m2.group(1))
        ctx.finish(data)
        if ctx.finished:
            return ctx.finished
    raise RuntimeError("analyst did not call finish() with valid findings")


def _run_loop(system: str, user: str, ctx: ToolContext, dossier: dict[str, Any], settings: Settings,
              on_event: Callable[[str], None] | None) -> AnalystFindings:
    """Tool-calling loop: the model reads pages, runs Code Mode programs and ends with finish()."""
    if not settings.gateway_api_key:
        raise RuntimeError("analyst requires GATEWAY_API_KEY")
    llm = ChatOpenAI(model=settings.agent_model, api_key=settings.gateway_api_key,
                     base_url=settings.gateway_base_url, temperature=0)
    llm = llm.bind_tools([ReadPage, Eval, Finish])
    msgs: list[Any] = [SystemMessage(content=system), HumanMessage(content=user)]
    eval_used = 0
    nudged = False
    for _ in range(settings.analyst_max_eval + settings.analyst_max_pages + 4):
        resp = llm.invoke(msgs)
        meta = getattr(resp, "usage_metadata", {}) or {}
        dossier["tokens"]["analyst"] += int(meta.get("total_tokens", 0)) if isinstance(meta, dict) else 0
        msgs.append(resp)
        calls = getattr(resp, "tool_calls", None) or []
        if not calls:
            if nudged:
                break
            nudged = True
            msgs.append(HumanMessage(content="Call finish with your findings now."))
            continue
        for c in calls:
            name, args = c["name"], c.get("args") or {}
            if name == "ReadPage":
                out = ctx.read_page(str(args.get("path", "")))
            elif name == "Eval":
                if eval_used >= settings.analyst_max_eval:
                    dossier["limits_hit"].append("eval")
                    out = {"error": "eval limit reached; call finish now with what you have"}
                else:
                    eval_used += 1
                    if on_event:
                        on_event("running metric checks")
                    out = run_analyst_eval(str(args.get("code", "")), ctx.eval_tools_dict(),
                                           timeout_s=settings.program_timeout_s)
            elif name == "Finish":
                try:
                    ctx.finish(args.get("findings") or {})
                    return ctx.finished
                except Exception as e:  # invalid findings: tell the model and let it retry
                    out = {"error": "invalid findings: %s" % str(e)[:500]}
            else:
                out = {"error": "unknown tool %s" % name}
            text = out if isinstance(out, str) else json.dumps(out, default=str)
            msgs.append(ToolMessage(content=text[:32000], tool_call_id=c["id"]))
    raise RuntimeError("analyst did not call finish() with valid findings")
