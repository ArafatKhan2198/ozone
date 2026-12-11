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

from recon_dashboards import dossier as dossier_mod
from recon_dashboards.bundle import Bundle
from recon_dashboards.dossier import AnalystFindings
from recon_dashboards.prom import Prom

_VAR_RE = re.compile(r"\$(\w+)")


def _substitute_vars(expr: str, variables: dict[str, list[str]] | None) -> str:
    if not variables:
        return expr.replace("$__range", "1h").replace("$__rate_interval", "1m")

    def repl(m: re.Match[str]) -> str:
        name = m.group(1)
        if name == "__range":
            return "1h"
        if name == "__rate_interval":
            return "1m"
        vals = variables.get(name)
        if not vals:
            return ".*"
        inner = "|".join(re.escape(v) for v in vals)
        return f"({inner})"

    return _VAR_RE.sub(repl, expr.replace("$__range", "1h").replace("$__rate_interval", "1m"))


class ToolContext:
    def __init__(
        self,
        prom: Prom,
        bundle: Bundle,
        dossier: dict[str, Any],
        *,
        on_page_read: Callable[[str], None] | None = None,
        eval_count: list[int] | None = None,
        page_read_limit: int = 8,
        tool_call_limit: int = 40,
    ):
        self.prom = prom
        self.bundle = bundle
        self.dossier = dossier
        self.on_page_read = on_page_read
        self.eval_count = eval_count or [0]
        self.page_read_limit = page_read_limit
        self.tool_call_limit = tool_call_limit
        self._tool_calls = 0
        self._finished: AnalystFindings | None = None

    def _bump(self) -> dict[str, str] | None:
        self._tool_calls += 1
        if self._tool_calls > self.tool_call_limit:
            self.dossier["limits_hit"].append("tool_calls")
            return {"error": "tool call limit reached"}
        return None

    def read_page(self, path: str) -> str | dict[str, Any]:
        err = self._bump()
        if err:
            return err
        if len(self.dossier["pages_read"]) >= self.page_read_limit and path not in self.dossier["pages_read"]:
            self.dossier["limits_hit"].append("page_reads")
            return {"error": "page read limit reached"}
        result = self.bundle.read_page(path)
        if isinstance(result, str):
            dossier_mod.record_page(self.dossier, path)
            if self.on_page_read:
                self.on_page_read(path)
        return result

    def page_for_metric(self, name: str) -> dict[str, Any]:
        err = self._bump()
        if err:
            return err
        page = self.bundle.page_for_metric(name)
        if not page:
            return {"error": "no catalog page for metric"}
        ent = self.bundle.catalog_entry(name)
        dossier_mod.record_catalog(self.dossier, name, ent)
        return {"page": page, "catalog": ent}

    def list_metrics(self, regex: str) -> list[dict[str, str]] | dict[str, str]:
        err = self._bump()
        if err:
            return err
        try:
            return self.prom.list_metrics(regex)
        except Exception as e:
            return {"error": str(e)}

    def label_values(self, metric: str, label: str) -> list[str] | dict[str, str]:
        err = self._bump()
        if err:
            return err
        try:
            result = self.prom.label_values(metric, label)
        except Exception as e:
            result = {"error": str(e)}
        if isinstance(result, list):
            dossier_mod.record_labels(self.dossier, metric, label, result)
        return result

    def probe(self, expr: str, range_s: int = 3600) -> dict[str, Any]:
        err = self._bump()
        if err:
            return err
        sub = _substitute_vars(expr, self._variables_from_dossier())
        try:
            result = self.prom.probe(sub, range_s)
        except Exception as e:
            result = {"ok": False, "error": str(e)}
        dossier_mod.record_probe(self.dossier, expr, result)
        return result

    def _variables_from_dossier(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for metric, labels in self.dossier.get("labels", {}).items():
            if "instance" in labels:
                out.setdefault("datanode", labels["instance"])
        return out

    def finish(self, findings: AnalystFindings | dict) -> dict[str, str]:
        if isinstance(findings, dict):
            findings = AnalystFindings.model_validate(findings)
        for m in findings.metrics:
            ent = self.bundle.catalog_entry(m.name)
            m.kind = ent.get("kind", m.kind)
            m.unit = ent.get("unit", m.unit)
            if not m.page:
                page = self.bundle.page_for_metric(m.name)
                if page:
                    m.page = page
            dossier_mod.record_catalog(self.dossier, m.name, ent)
        self._finished = findings
        self.dossier["findings"] = findings.model_dump()
        return {"status": "ok"}

    @property
    def finished(self) -> AnalystFindings | None:
        return self._finished

    def eval_tools_dict(self) -> dict[str, Callable[..., Any]]:
        return {
            "list_metrics": self.list_metrics,
            "label_values": self.label_values,
            "probe": self.probe,
            "page_for_metric": self.page_for_metric,
            "read_page": self.read_page,
        }

    def make_eval_js_bindings(self) -> str:
        return json.dumps(
            {name: f"__py_{name}__" for name in self.eval_tools_dict().keys()},
            separators=(",", ":"),
        )