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

import math
import re
import time
from typing import Any

import requests


class Prom:
    def __init__(self, base_url: str, timeout_s: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self._metric_names: set[str] | None = None

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        r = requests.get(
            f"{self.base_url}{path}",
            params=params,
            timeout=self.timeout_s,
        )
        r.raise_for_status()
        body = r.json()
        if body.get("status") != "success":
            raise RuntimeError(body.get("error", "prometheus error"))
        return body["data"]

    def metric_names(self) -> set[str]:
        if self._metric_names is None:
            data = self._get("/api/v1/label/__name__/values")
            self._metric_names = set(data)
        return self._metric_names

    def list_metrics(self, regex: str, limit: int = 100) -> list[dict[str, str]]:
        try:
            pat = re.compile(regex)
        except re.error as e:
            return [{"error": f"bad regex: {e}"}]
        meta = self._get("/api/v1/metadata")
        out = []
        for name in sorted(self.metric_names()):
            if pat.search(name):
                mtype = "unknown"
                if name in meta and meta[name]:
                    mtype = meta[name][0].get("type", "unknown")
                out.append({"name": name, "type": mtype})
                if len(out) >= limit:
                    break
        return out

    def label_values(self, metric: str, label: str, limit: int = 50) -> list[str] | dict[str, str]:
        try:
            data = self._get(
                "/api/v1/series",
                {"match[]": metric, "start": time.time() - 86400},
            )
        except Exception as e:
            return {"error": str(e)}
        vals: set[str] = set()
        for s in data:
            if label in s:
                vals.add(str(s[label]))
                if len(vals) >= limit:
                    break
        return sorted(vals)[:limit]

    def query(self, expr: str, time_s: float | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {"query": expr}
        if time_s is not None:
            params["time"] = time_s
        return self._get("/api/v1/query", params)

    def query_range(
        self,
        expr: str,
        start: float,
        end: float,
        step: float,
    ) -> dict[str, Any]:
        step = max(step, 15.0)
        if end - start > 86400:
            start = end - 86400
        return self._get(
            "/api/v1/query_range",
            {"query": expr, "start": start, "end": end, "step": step},
        )

    def probe(self, expr: str, range_s: int = 3600) -> dict[str, Any]:
        end = time.time()
        start = end - min(range_s, 86400)
        step = max(15.0, (end - start) / 200)
        try:
            data = self.query_range(expr, start, end, step)
        except Exception as e:
            return {"ok": False, "error": str(e)}
        series = data.get("result", [])
        if len(series) > 500:
            return {
                "ok": True,
                "series": len(series),
                "summarized": True,
                "labels": list(series[0].get("metric", {}).keys())[:10],
            }
        values: list[float] = []
        labels_sample: dict[str, str] = {}
        for s in series[:5]:
            labels_sample.update({k: str(v) for k, v in s.get("metric", {}).items()})
            for _, v in s.get("values", []):
                try:
                    values.append(float(v))
                except (TypeError, ValueError):
                    pass
        if not values and series:
            for _, v in series[0].get("value", ["", "0"]):
                pass
            if series[0].get("value"):
                try:
                    values.append(float(series[0]["value"][1]))
                except (TypeError, ValueError, IndexError):
                    pass
        if not values:
            return {"ok": True, "series": len(series), "labels": labels_sample, "all_zero": True}
        mn, mx = min(values), max(values)
        last = values[-1]
        all_zero = all(abs(x) < 1e-12 for x in values)
        constant = all(math.isclose(x, values[0], rel_tol=0, abs_tol=1e-9) for x in values)
        return {
            "ok": True,
            "series": len(series),
            "labels": labels_sample,
            "min": mn,
            "max": mx,
            "last": last,
            "all_zero": all_zero,
            "constant": constant,
        }