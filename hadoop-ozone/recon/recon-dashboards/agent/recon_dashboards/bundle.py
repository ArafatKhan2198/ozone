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
import sys
from pathlib import Path

import yaml

from recon_dashboards.config import catalog_root

METRIC_ROW = re.compile(
    r"^\|\s*`([^`]+)`\s*\|\s*([^|]+)\|\s*([^|]+)\|",
    re.MULTILINE,
)
QUANTILE = re.compile(r"\d+s\d+th_percentile")


class Bundle:
    def __init__(self, bundle_dir: Path):
        self.root = bundle_dir.resolve()
        self.catalog_root = catalog_root(self.root)
        tools = str(self.catalog_root / "tools")
        if tools not in sys.path:
            sys.path.insert(0, tools)
        import collect  # catalog/tools/collect.py, shared with the catalog build

        self._normalize, self._split_stat = collect.normalize, collect.split_stat
        self.metric_pages: dict[str, str] = json.loads(
            (self.root / "metric-pages.json").read_text(encoding="utf-8")
        )
        index_path = self.catalog_root / "INDEX.json"
        self.index: dict[str, dict] = (
            json.loads(index_path.read_text(encoding="utf-8")) if index_path.is_file() else {}
        )
        self.never_update: set[str] = set()
        groups = self.catalog_root / "okf_src" / "groups"
        if groups.is_dir():
            for p in groups.glob("*.yaml"):
                data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
                for n in data.get("never_update") or []:
                    self.never_update.add(n)
        self._page_cache: dict[str, str] = {}

    def _safe_path(self, path: str) -> Path | None:
        path = path.strip().lstrip("/")
        full = (self.root / path).resolve()
        if not str(full).startswith(str(self.root)):
            return None
        if not full.is_file():
            return None
        return full

    def read_page(self, path: str) -> str | dict[str, str]:
        full = self._safe_path(path)
        if full is None:
            return {"error": "page not found or path outside bundle"}
        if path not in self._page_cache:
            self._page_cache[path] = full.read_text(encoding="utf-8")
        return self._page_cache[path]

    def page_for_metric(self, name: str) -> str | None:
        if name in self.metric_pages:
            return self.metric_pages[name]
        norm = self._normalize(name)
        if norm in self.metric_pages:
            return self.metric_pages[norm]
        base, _ = self._split_stat(norm)
        if base in self.metric_pages:
            return self.metric_pages[base]
        for key, page in self.metric_pages.items():
            if key.startswith(base.split("_")[0]) and name.startswith(key.split("_")[0]):
                continue
        return self.metric_pages.get(norm) or self.metric_pages.get(base)

    def catalog_entry(self, name: str) -> dict:
        entry = {
            "kind": "unknown",
            "unit": "short",
            "meaning": "",
            "usage": "",
            "never_update": name in self.never_update,
        }
        if name in self.index:
            ix = self.index[name]
            entry["kind"] = ix.get("kind", entry["kind"])
            entry["unit"] = ix.get("unit", entry["unit"])
            entry["meaning"] = ix.get("meaning", "")
        page = self.page_for_metric(name)
        if page:
            text = self.read_page(page)
            if isinstance(text, str):
                for m in METRIC_ROW.finditer(text):
                    if m.group(1) == name:
                        entry["kind"] = m.group(2).strip()
                        entry["unit"] = m.group(3).strip()
                        parts = m.group(0).split("|")
                        if len(parts) >= 7:
                            entry["usage"] = parts[6].strip()
                        break
        if name in self.never_update:
            entry["never_update"] = True
        return entry

    def analyst_bootstrap_text(self) -> str:
        parts = []
        for rel in ("index.md", "references/how-to-use.md", "references/charting-rules.md"):
            t = self.read_page(rel)
            if isinstance(t, str):
                parts.append(f"--- {rel} ---\n{t}")
        return "\n\n".join(parts)

    def is_quantile_metric(self, name: str) -> bool:
        if QUANTILE.search(name):
            return True
        ent = self.catalog_entry(name)
        return ent.get("kind") == "quantiles"