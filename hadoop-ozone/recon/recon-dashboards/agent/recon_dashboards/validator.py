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

import re
import time
from typing import Any

from promql_parser import parse as promql_parse

from recon_dashboards.bundle import Bundle
from recon_dashboards.definition import (
    PLAIN_TEXT_RE,
    iter_panels,
    panel_queries,
    validate_schema,
)
from recon_dashboards.prom import Prom

VAR_RE = re.compile(r"\$(\w+)")
TIME_FORBIDDEN = re.compile(
    r"_(avg_time|i_min_time|i_max_time|min_time|max_time|stdev_time)(?=[\[{,\)]|$)"
)
RATE_FUNCS = re.compile(r"\b(rate|irate|increase)\s*\(")
AGG_FUNCS = re.compile(r"\b(sum|avg|max|min|topk|bottomk|count|group)\b")
PERCENTILE_IN_EXPR = re.compile(r"\d+s\d+th_percentile")
CATCH_ALL = re.compile(r'\{[^}]*__name__\s*=~')
WINDOW_RE = re.compile(r"\[(\d+)([smhdwy])\]")
METRIC_RE = re.compile(r"\b([a-zA-Z_:][a-zA-Z0-9_:]*)\b")


def _promql_regex_value(value: str) -> str:
    """Regex-escape for a PromQL double-quoted matcher; double every backslash."""
    return re.escape(value).replace("\\", "\\\\")


def _substitute(expr: str, variables: dict[str, list[str]] | None = None) -> str:
    expr = expr.replace("$__range", "1h").replace("$__rate_interval", "1m")
    if not variables:
        return VAR_RE.sub(".*", expr)

    def repl(m: re.Match[str]) -> str:
        v = m.group(1)
        if v in ("__range", "__rate_interval"):
            return "1m"
        vals = variables.get(v)
        if not vals:
            return ".*"
        return "(" + "|".join(_promql_regex_value(x) for x in vals) + ")"

    return VAR_RE.sub(repl, expr)


def _window_seconds(m: re.Match[str]) -> int:
    n = int(m.group(1))
    u = m.group(2)
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}[u]
    return n * mult


_AGG_CALL = re.compile(r"\b(?:avg|sum)\b(?:\s+(?:by|without)\s*\([^)]*\))?\s*\(")
_RATE_CALL = re.compile(r"\b(?:rate|irate|increase)\s*\(")


def _call_args(expr: str, call_re: re.Pattern) -> list[str]:
    """Text between the parentheses of every call that matches call_re (balanced scan)."""
    out = []
    for m in call_re.finditer(expr):
        depth, i = 1, m.end()
        while i < len(expr) and depth:
            depth += {"(": 1, ")": -1}.get(expr[i], 0)
            i += 1
        out.append(expr[m.end():i - 1])
    return out


def _metric_names_in_expr(expr: str) -> list[str]:
    try:
        parsed = promql_parse(_substitute(expr))
    except Exception:
        return []
    names: list[str] = []

    def walk(node: Any):
        if node is None:
            return
        cls = type(node).__name__
        if cls == "VectorSelector" and hasattr(node, "name"):
            names.append(str(node.name))
        for attr in ("args", "expr", "lhs", "rhs", "left", "right", "vector_selector", "param"):
            if hasattr(node, attr):
                child = getattr(node, attr)
                if isinstance(child, list):
                    for c in child:
                        walk(c)
                else:
                    walk(child)

    walk(parsed)
    if not names:
        skip = {"sum", "rate", "irate", "increase", "by", "without", "on", "ignoring", "group_left", "group_right", "or", "and",
                "unless", "avg", "max", "min", "topk", "bottomk", "count", "group", "quantile", "stddev", "stdvar", "offset",
                "bool", "clamp_min", "clamp_max", "clamp", "histogram_quantile", "label_replace", "label_join", "abs", "ceil",
                "floor", "round", "sqrt", "exp", "ln", "log2", "log10", "delta", "idelta", "deriv", "predict_linear",
                "vector", "scalar", "time", "timestamp", "sort", "sort_desc", "changes", "resets", "absent", "absent_over_time",
                "avg_over_time", "max_over_time", "min_over_time", "sum_over_time", "count_over_time", "quantile_over_time",
                "last_over_time", "present_over_time", "stddev_over_time", "day_of_week", "hour", "minute"}
        for tok in METRIC_RE.findall(expr):
            if tok not in skip and "_" in tok:
                names.append(tok)
    return names


def validate(
    definition: dict[str, Any],
    prom: Prom,
    bundle: Bundle,
) -> list[dict[str, str]]:
    problems: list[dict[str, str]] = []

    def add(rule: str, panel: str, message: str):
        problems.append({"rule": rule, "panel": panel, "message": message})

    for msg in validate_schema(definition):
        add("1", "", msg)

    var_names = {v["name"]: v for v in definition.get("variables", [])}
    var_values = {
        v["name"]: v.get("values") or []
        for v in definition.get("variables", [])
    }

    prom_names = None

    def prom_set() -> set[str]:
        nonlocal prom_names
        if prom_names is None:
            try:
                prom_names = prom.metric_names()
            except Exception:
                prom_names = set()
        return prom_names

    def check_plain(rule: str, panel_id: str, text: str, field: str):
        if text and PLAIN_TEXT_RE.search(text):
            add(rule, panel_id, f"{field} is not plain text")

    for sec in definition.get("sections", []):
        check_plain("12", "", sec.get("title", ""), "section title")
    for _, p in iter_panels(definition):
        for field in ("title", "description", "note", "text"):
            if field in p:
                check_plain("12", p.get("id", ""), str(p.get(field) or ""), field)
    for n in definition.get("notes", []):
        check_plain("12", "", n.get("text", ""), "note")

    time_from = definition.get("time", {}).get("from", "now-1h")
    range_s = 3600
    if "1h" in time_from:
        range_s = 3600
    elif "30m" in time_from:
        range_s = 1800

    end = time.time()

    for _, panel in iter_panels(definition):
        pid = panel.get("id", "")
        repeat = panel.get("repeatBy")
        for q in panel_queries(panel):
            if not q or not q.get("expr"):
                continue
            expr = q["expr"]
            sub = _substitute(expr, var_values)

            for vname in VAR_RE.findall(expr):
                if vname not in var_names and vname not in ("__range", "__rate_interval"):
                    add("1", pid, f"unknown variable ${vname}")

            try:
                promql_parse(sub)
            except Exception as e:
                add("1", pid, f"invalid PromQL: {e}")

            if CATCH_ALL.search(sub) or re.search(r'\{[^}]*\}', sub) and not _metric_names_in_expr(expr):
                if "__name__" in sub:
                    add("9", pid, "catch-all __name__ selector")

            for w in WINDOW_RE.finditer(sub):
                if _window_seconds(w) < 60:
                    add("7", pid, f"range window {w.group(0)} is shorter than 1m")

            rate_args = _call_args(sub, _RATE_CALL)
            if any(TIME_FORBIDDEN.search(a) for a in rate_args):
                add("5", pid, "rate/increase on avg_time or min/max time metric")

            if any(PERCENTILE_IN_EXPR.search(a) for a in _call_args(sub, _AGG_CALL)):
                add("6", pid, "avg or sum across percentile gauges")

            names = _metric_names_in_expr(expr)
            if not names and "{" not in expr.split("(")[0]:
                add("9", pid, "query has no metric name")

            for mname in names:
                if mname in bundle.never_update:
                    add("10", pid, f"metric {mname} is in never_update list")
                if mname not in prom_set():
                    add("2", pid, f"metric {mname} not in Prometheus")
                ent = bundle.catalog_entry(mname)
                if any(mname in a for a in rate_args) and ent.get("kind") == "gauge":
                    usage = (ent.get("usage") or "").lower()
                    if "rate(" not in usage and "increase(" not in usage and not mname.endswith("_num_ops"):
                        add("4", pid, f"rate/increase on gauge {mname}")

            try:
                data = prom.probe(sub, range_s)
            except Exception as e:
                add("3", pid, f"query failed: {e}")
                continue
            if not data.get("ok"):
                add("3", pid, data.get("error", "query error"))
            elif data.get("series", 0) == 0:
                add("3", pid, "query returned no series")

            series = data.get("series", 0)
            if series > 50 and not repeat and not AGG_FUNCS.search(sub):
                add("8", pid, f"query returns {series} series without aggregation")

            if len(names) == 1:
                ent = bundle.catalog_entry(names[0])
                _check_unit(add, pid, panel.get("unit", ""), ent, expr)

    return problems


def _check_unit(add, pid: str, unit: str, ent: dict, expr: str):
    cu = (ent.get("unit") or "short").lower()
    if not unit:
        return
    if cu in ("ops", "count") and unit not in ("ops", "short"):
        add("11", pid, f"unit {unit} does not match catalog ops/count")
    if cu == "bytes":
        if RATE_FUNCS.search(expr) and unit not in ("Bps", "bytes"):
            add("11", pid, "byte counter under rate should use Bps")
        if not RATE_FUNCS.search(expr) and unit not in ("bytes", "short"):
            add("11", pid, "byte counter should use bytes")
    if cu in ("ms", "ns", "us", "s") and unit not in (cu, "short"):
        add("11", pid, f"time unit mismatch catalog {cu}")
    if cu in ("ratio", "percentunit") and unit not in ("percentunit", "percent", "short"):
        add("11", pid, "ratio metric should use percentunit")