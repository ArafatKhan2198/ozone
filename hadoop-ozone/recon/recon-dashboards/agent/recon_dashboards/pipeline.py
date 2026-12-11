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

import time
from typing import Any, Callable, Iterator

from recon_dashboards import dossier as dossier_mod
from recon_dashboards.analyst import run_analyst
from recon_dashboards.bundle import Bundle
from recon_dashboards.config import Settings
from recon_dashboards.designer import run_designer
from recon_dashboards.dossier import facts_for_sandbox
from recon_dashboards.grafana import upload_grafana
from recon_dashboards.prom import Prom
from recon_dashboards.sandbox import run_designer_program
from recon_dashboards.validator import validate


def _merge_missing_notes(defn: dict[str, Any], dossier: dict[str, Any]) -> list[dict[str, str]]:
    notes = list(defn.get("notes") or [])
    existing = {n.get("text", "") for n in notes}
    findings = dossier.get("findings") or {}
    for m in findings.get("missing") or []:
        text = m.get("wanted", "")
        if m.get("reason"):
            text = f"{text}: {m['reason']}"
        if text and text not in existing and not any(m.get("wanted", "")[:40] in e for e in existing):
            notes.append({"kind": "missing", "text": text[:300]})
            existing.add(text)
    return notes


def generate(
    request: str,
    settings: Settings,
    *,
    to_grafana: bool = False,
    on_event: Callable[[dict[str, Any]], None] | None = None,
    analyst_llm_turn: Callable[..., Any] | None = None,
    designer_llm_call: Callable[[str], tuple[str, int]] | None = None,
) -> dict[str, Any]:
    start = time.time()
    prom = Prom(settings.prom_url, settings.prom_timeout_s)
    bundle = Bundle(settings.bundle_dir)
    dossier = dossier_mod.new_dossier(request)

    def emit(step: str, **extra: Any):
        if on_event:
            on_event({"event": "step", "text": step, **extra})

    emit("analyst")
    run_analyst(
        request,
        dossier,
        prom,
        bundle,
        settings,
        on_event=lambda t: emit(t),
        llm_turn=analyst_llm_turn,
    )

    emit("designer")
    program, _ = run_designer(dossier, settings, llm_call=designer_llm_call)
    if not program:
        return {
            "event": "done",
            "accepted": False,
            "problems": [{"rule": "0", "panel": "", "message": "designer produced no program"}],
            "seconds": time.time() - start,
            "tokens": dossier["tokens"],
        }

    def run_program(prog: str) -> tuple[dict[str, Any] | None, list[dict[str, str]]]:
        facts = facts_for_sandbox(dossier)
        out = run_designer_program(
            prog,
            facts,
            timeout_s=settings.program_timeout_s,
            memory_mb=settings.program_memory_mb,
        )
        if "error" in out:
            return None, [{"rule": "sdk", "panel": "", "message": out["error"]}]
        defn = out["definition"]
        problems = validate(defn, prom, bundle)
        return defn, problems

    defn, problems = run_program(program)
    repairs = 0
    while problems and repairs < settings.designer_max_repairs:
        repairs += 1
        emit(f"repair {repairs}")
        program, _ = run_designer(
            dossier,
            settings,
            llm_call=designer_llm_call,
            repair=problems,
            last_program=program,
        )
        if not program:
            break
        defn, problems = run_program(program)

    accepted = defn is not None and not problems
    if defn:
        defn["notes"] = _merge_missing_notes(defn, dossier)
    if to_grafana and defn and accepted:
        try:
            upload_grafana(defn, settings)
            emit("uploaded to grafana")
        except Exception as e:
            emit(f"grafana upload failed: {e}")

    return {
        "event": "done",
        "definition": defn,
        "notes": (defn or {}).get("notes", []),
        "problems": problems,
        "accepted": accepted,
        "tokens": dossier["tokens"],
        "seconds": round(time.time() - start, 2),
        "dossier": dossier,
    }


def generate_stream(request: str, settings: Settings) -> Iterator[str]:
    import json
    import queue
    import threading

    q: queue.Queue = queue.Queue()
    done = object()

    def work():
        try:
            result = generate(request, settings, on_event=q.put)
            q.put({k: v for k, v in result.items() if k != "dossier"})
        except Exception as e:  # LLM or Prometheus unreachable, etc. Never include settings (they hold the key).
            q.put({"event": "error", "accepted": False, "error": "%s: %s" % (type(e).__name__, str(e)[:200])})
        finally:
            q.put(done)

    threading.Thread(target=work, daemon=True).start()
    deadline = time.time() + settings.request_timeout_s
    while True:
        try:
            item = q.get(timeout=max(0.1, deadline - time.time()))
        except queue.Empty:
            yield json.dumps({"event": "error", "accepted": False,
                              "error": "timed out after %ds" % settings.request_timeout_s}) + "\n"
            return
        if item is done:
            return
        yield json.dumps(item) + "\n"
