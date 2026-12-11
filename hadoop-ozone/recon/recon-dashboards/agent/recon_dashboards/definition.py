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
from typing import Any

import jsonschema

from jsonschema import Draft202012Validator

UNITS = frozenset(
    {"ops", "Bps", "bytes", "ns", "us", "ms", "s", "percent", "percentunit", "short", "dateTimeAsIso"}
)
PANEL_TYPES = frozenset({"timeseries", "stat", "gauge", "bar", "table", "heatmap", "text"})
NOTE_KINDS = frozenset({"missing", "alternative", "limitation", "idle"})
THRESHOLD_COLORS = frozenset({"green", "yellow", "orange", "red", "blue", "grey"})
PLAIN_TEXT_RE = re.compile(r"(<|>|javascript:|\[[^\]]+\]\([^)]+\))")

MAX_TITLE = 100
MAX_DESC = 300
MAX_NOTE = 300
MAX_PANELS = 30
MAX_QUERIES = 6
MAX_VARIABLES = 10

DEFINITION_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["version", "title", "time", "refresh", "variables", "sections"],
    "additionalProperties": True,
    "properties": {
        "version": {"type": "integer", "const": 1},
        "title": {"type": "string", "maxLength": MAX_TITLE},
        "description": {"type": "string", "maxLength": MAX_DESC},
        "time": {
            "type": "object",
            "required": ["from", "to"],
            "properties": {"from": {"type": "string"}, "to": {"type": "string"}},
        },
        "refresh": {"type": "string"},
        "variables": {
            "type": "array",
            "maxItems": MAX_VARIABLES,
            "items": {
                "type": "object",
                "required": ["name", "label"],
                "properties": {
                    "name": {"type": "string"},
                    "label": {"type": "string"},
                    "multi": {"type": "boolean"},
                    "includeAll": {"type": "boolean"},
                    "query": {
                        "type": "object",
                        "required": ["metric", "label"],
                        "properties": {"metric": {"type": "string"}, "label": {"type": "string"}},
                    },
                    "values": {"type": "array", "items": {"type": "string"}},
                },
            },
        },
        "sections": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["title", "panels"],
                "properties": {
                    "title": {"type": "string", "maxLength": MAX_TITLE},
                    "panels": {"type": "array", "maxItems": MAX_PANELS},
                },
            },
        },
        "notes": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["kind", "text"],
                "properties": {
                    "kind": {"type": "string", "enum": sorted(NOTE_KINDS)},
                    "text": {"type": "string", "maxLength": MAX_NOTE},
                },
            },
        },
    },
}

_PANEL_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["id", "type", "title"],
    "properties": {
        "id": {"type": "string"},
        "type": {"type": "string", "enum": sorted(PANEL_TYPES)},
        "title": {"type": "string", "maxLength": MAX_TITLE},
        "description": {"type": "string", "maxLength": MAX_DESC},
        "unit": {"type": "string", "enum": sorted(UNITS)},
        "width": {"type": "integer", "minimum": 1, "maximum": 12},
        "height": {"type": "integer", "minimum": 4, "maximum": 16},
        "stack": {"type": "boolean"},
        "queries": {"type": "array", "maxItems": MAX_QUERIES},
        "query": {"type": "object"},
        "repeatBy": {"type": ["string", "null"]},
        "onClick": {"type": ["object", "null"]},
        "thresholds": {"type": "array"},
        "note": {"type": ["string", "null"], "maxLength": MAX_NOTE},
        "text": {"type": "string"},
        "columns": {"type": "array"},
        "by": {"type": "string"},
        "horizontal": {"type": "boolean"},
        "min": {"type": "number"},
        "max": {"type": "number"},
    },
}


class DefinitionError(Exception):
    pass


def validate_schema(defn: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    validator = Draft202012Validator(DEFINITION_SCHEMA)
    for e in sorted(validator.iter_errors(defn), key=lambda x: list(x.path)):
        errors.append(f"schema: {e.message} at {'/'.join(map(str, e.path))}")
    panel_count = 0
    var_names = {v.get("name") for v in defn.get("variables", [])}
    for sec in defn.get("sections", []):
        for p in sec.get("panels", []):
            panel_count += 1
            pv = Draft202012Validator(_PANEL_SCHEMA)
            for e in pv.iter_errors(p):
                errors.append(f"schema: panel {p.get('id')}: {e.message}")
            if p.get("type") not in PANEL_TYPES:
                errors.append(f"schema: unknown panel type {p.get('type')}")
            unit = p.get("unit")
            if unit and unit not in UNITS:
                errors.append(f"schema: bad unit {unit}")
            for field in ("title", "description", "note", "text"):
                if field in p and p[field] and PLAIN_TEXT_RE.search(str(p[field])):
                    errors.append(f"schema: panel {p.get('id')} {field} is not plain text")
            rb = p.get("repeatBy")
            if rb and rb not in var_names:
                errors.append(f"schema: repeatBy references unknown variable {rb}")
            oc = p.get("onClick")
            if oc and oc.get("setVariable") not in var_names:
                errors.append(f"schema: onClick references unknown variable {oc.get('setVariable')}")
            nq = len(p.get("queries") or [])
            if p.get("query"):
                nq = max(nq, 1)
            if nq > MAX_QUERIES:
                errors.append(f"schema: panel {p.get('id')} has too many queries")
    if panel_count > MAX_PANELS:
        errors.append(f"schema: too many panels ({panel_count} > {MAX_PANELS})")
    for v in defn.get("variables", []):
        if not v.get("query") and not v.get("values"):
            errors.append(f"schema: variable {v.get('name')} needs query or values")
    return errors


def iter_panels(defn: dict[str, Any]):
    for sec in defn.get("sections", []):
        for p in sec.get("panels", []):
            yield sec, p


def panel_queries(panel: dict[str, Any]) -> list[dict[str, Any]]:
    if panel.get("type") == "table":
        return [c.get("query") for c in panel.get("columns", []) if c.get("query")]
    qs = list(panel.get("queries") or [])
    if panel.get("query"):
        qs.append(panel["query"])
    return [q for q in qs if q]


def example_definition() -> dict[str, Any]:
    return {
        "version": 1,
        "title": "DataNode read path",
        "description": "Short-circuit versus gRPC reads on each DataNode.",
        "time": {"from": "now-1h", "to": "now"},
        "refresh": "30s",
        "variables": [
            {
                "name": "datanode",
                "label": "DataNode",
                "query": {"metric": "storage_container_metrics_num_get_block", "label": "instance"},
                "multi": True,
                "includeAll": True,
            }
        ],
        "sections": [
            {
                "title": "Throughput",
                "panels": [
                    {
                        "id": "p1",
                        "type": "timeseries",
                        "title": "GetBlock per second: short-circuit vs gRPC",
                        "description": "Short-circuit is the local domain-socket path; gRPC is the total minus local.",
                        "unit": "ops",
                        "width": 12,
                        "height": 8,
                        "stack": False,
                        "queries": [
                            {
                                "expr": 'sum by (instance) (rate(storage_container_metrics_num_local_get_block{instance=~"$datanode"}[1m]))',
                                "legend": "short-circuit {{instance}}",
                            }
                        ],
                        "repeatBy": None,
                        "onClick": {"setVariable": "datanode", "fromLabel": "instance"},
                        "thresholds": [],
                        "note": None,
                    }
                ],
            }
        ],
        "notes": [
            {
                "kind": "missing",
                "text": "No metric counts short-circuit bytes; bytes panels show gRPC only.",
            }
        ],
    }