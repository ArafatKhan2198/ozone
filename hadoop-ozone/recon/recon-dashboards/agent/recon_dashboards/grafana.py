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
from typing import Any

import requests

from recon_dashboards.config import Settings
from recon_dashboards.definition import iter_panels

UNIT_MAP = {
    "ops": "ops",
    "Bps": "Bps",
    "bytes": "bytes",
    "ns": "ns",
    "us": "µs",
    "ms": "ms",
    "s": "s",
    "percent": "percent",
    "percentunit": "percentunit",
    "short": "short",
    "dateTimeAsIso": "dateTimeAsIso",
}

PANEL_MAP = {
    "timeseries": "timeseries",
    "stat": "stat",
    "gauge": "gauge",
    "bar": "barchart",
    "table": "table",
    "heatmap": "heatmap",
    "text": "text",
}


def definition_to_grafana(defn: dict[str, Any]) -> dict[str, Any]:
    y = 0
    panels: list[dict[str, Any]] = []
    pid = 1
    for sec in defn.get("sections", []):
        panels.append(
            {
                "id": pid,
                "type": "row",
                "title": sec.get("title", ""),
                "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
                "collapsed": False,
            }
        )
        pid += 1
        y += 1
        row_y = y
        for p in sec.get("panels", []):
            w = int(p.get("width", 12)) * 2
            h = int(p.get("height", 8))
            grafana_type = PANEL_MAP.get(p.get("type", "timeseries"), "timeseries")
            unit = UNIT_MAP.get(p.get("unit", "short"), "short")
            targets = []
            if p.get("type") == "table":
                for col in p.get("columns", []):
                    q = col.get("query") or {}
                    targets.append({"expr": q.get("expr", ""), "legendFormat": col.get("label", "")})
            else:
                for q in p.get("queries") or []:
                    targets.append({"expr": q.get("expr", ""), "legendFormat": q.get("legend", "")})
                if p.get("query"):
                    targets.append({"expr": p["query"].get("expr", ""), "legendFormat": p["query"].get("legend", "")})
            field_config: dict[str, Any] = {"defaults": {"unit": unit}, "overrides": []}
            links = []
            oc = p.get("onClick")
            if oc and oc.get("setVariable"):
                links.append(
                    {
                        "title": f"Filter {oc['setVariable']}",
                        "url": "",
                        "onClick": "setVariable",
                    }
                )
            panel_obj: dict[str, Any] = {
                "id": pid,
                "type": grafana_type,
                "title": p.get("title", ""),
                "description": p.get("description", ""),
                "gridPos": {"h": h, "w": w, "x": 0, "y": row_y},
                "datasource": {"type": "prometheus"},
                "fieldConfig": field_config,
                "targets": targets,
                "links": links,
            }
            if p.get("repeatBy"):
                panel_obj["repeat"] = f"${p['repeatBy']}"
            if p.get("type") == "text":
                panel_obj["options"] = {"content": p.get("text", ""), "mode": "markdown"}
            panels.append(panel_obj)
            pid += 1
            row_y += h
        y = row_y

    templating = []
    for v in defn.get("variables", []):
        if v.get("query"):
            templating.append(
                {
                    "name": v["name"],
                    "label": v.get("label", v["name"]),
                    "type": "query",
                    "query": f'label_values({v["query"]["metric"]}, {v["query"]["label"]})',
                    "multi": bool(v.get("multi")),
                    "includeAll": bool(v.get("includeAll")),
                }
            )
        elif v.get("values"):
            templating.append(
                {
                    "name": v["name"],
                    "label": v.get("label", v["name"]),
                    "type": "custom",
                    "query": ",".join(v["values"]),
                    "multi": bool(v.get("multi")),
                    "includeAll": bool(v.get("includeAll")),
                }
            )

    return {
        "title": defn.get("title", "Dashboard"),
        "description": defn.get("description", ""),
        "tags": ["recon-agent"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": defn.get("refresh", "30s"),
        "time": defn.get("time", {"from": "now-1h", "to": "now"}),
        "templating": {"list": templating},
        "panels": panels,
    }


def upload_grafana(defn: dict[str, Any], settings: Settings) -> dict[str, Any]:
    body = definition_to_grafana(defn)
    url = settings.grafana_url.rstrip("/") + "/api/dashboards/db"
    payload = {"dashboard": body, "overwrite": True, "message": "recon-dashboards agent"}
    r = requests.post(
        url,
        auth=(settings.grafana_user, settings.grafana_password),
        headers={"Content-Type": "application/json"},
        data=json.dumps(payload),
        timeout=30,
    )
    r.raise_for_status()
    return r.json()