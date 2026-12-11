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

from typing import Any, Literal

from pydantic import BaseModel, Field


class MetricFinding(BaseModel):
    name: str
    why: str
    page: str = ""
    kind: str = ""
    unit: str = ""
    chart: str = ""


class QueryFinding(BaseModel):
    expr: str
    shows: str
    tested: bool = False


class MissingFinding(BaseModel):
    wanted: str
    reason: str
    alternative: str = ""


class AnalystFindings(BaseModel):
    interpretation: str
    metrics: list[MetricFinding] = Field(default_factory=list)
    queries: list[QueryFinding] = Field(default_factory=list)
    missing: list[MissingFinding] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


NoteKind = Literal["missing", "alternative", "limitation", "idle"]


def new_dossier(request: str) -> dict[str, Any]:
    return {
        "request": request,
        "findings": {},
        "pages_read": [],
        "probes": {},
        "labels": {},
        "catalog": {},
        "limits_hit": [],
        "tokens": {"analyst": 0, "designer": 0},
    }


def record_page(dossier: dict[str, Any], path: str) -> None:
    if path not in dossier["pages_read"]:
        dossier["pages_read"].append(path)


def record_probe(dossier: dict[str, Any], expr: str, result: dict[str, Any]) -> None:
    dossier["probes"][expr] = result


def record_labels(
    dossier: dict[str, Any], metric: str, label: str, values: list[str] | dict[str, str],
) -> None:
    if isinstance(values, dict):
        return
    dossier["labels"].setdefault(metric, {})[label] = values


def record_catalog(dossier: dict[str, Any], name: str, entry: dict[str, Any]) -> None:
    dossier["catalog"][name] = entry


def facts_for_sandbox(dossier: dict[str, Any]) -> dict[str, Any]:
    findings = dossier.get("findings") or {}
    metrics = findings.get("metrics", []) if isinstance(findings, dict) else []
    return {"labels": dossier.get("labels", {}), "metrics": metrics}