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

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from recon_dashboards.config import Settings
from recon_dashboards.pipeline import generate

GOOD_PROGRAM = """
const d = dashboard({ title: "Test", description: "d", time: "1h" });
d.section("S").timeseries({
  title: "Up",
  description: "cluster health",
  unit: "short",
  width: 12,
  queries: [q("up", "up")]
});
return d.build();
"""

BAD_PROGRAM = """
const d = dashboard({ title: "Test", time: "1h" });
d.section("S").timeseries({
  title: "Bad",
  description: "x",
  unit: "ops",
  width: 12,
  queries: [q("rate(not_a_metric_xyz[1m])")]
});
return d.build();
"""


def _settings():
    s = Settings()
    s.bundle_dir = Path(__file__).resolve().parents[2] / "catalog" / "okf"
    return s


def _fake_analyst_turn(msgs):
    findings = {
        "interpretation": "test dashboard",
        "metrics": [{"name": "up", "why": "health", "chart": "as is"}],
        "queries": [{"expr": "up", "shows": "up", "tested": True}],
        "missing": [],
        "notes": [],
    }
    return f'finish({json.dumps(findings)})', 10


def test_pipeline_accepted():
    calls = {"n": 0}

    def designer_call(prompt):
        calls["n"] += 1
        return f"```js\n{GOOD_PROGRAM}\n```", 5

    with patch("recon_dashboards.pipeline.Prom") as prom_cls:
        prom = MagicMock()
        prom.metric_names.return_value = {"up"}
        prom.probe.return_value = {"ok": True, "series": 11}
        prom_cls.return_value = prom
        result = generate(
            "test",
            _settings(),
            analyst_llm_turn=lambda m: _fake_analyst_turn(m),
            designer_llm_call=designer_call,
        )
    assert result["accepted"] is True
    assert calls["n"] == 1


def test_pipeline_repair_then_accept():
    calls = {"n": 0}

    def designer_call(prompt):
        calls["n"] += 1
        if calls["n"] == 1:
            return f"```js\n{BAD_PROGRAM}\n```", 5
        return f"```js\n{GOOD_PROGRAM}\n```", 5

    with patch("recon_dashboards.pipeline.Prom") as prom_cls:
        prom = MagicMock()
        prom.metric_names.return_value = {"up", "not_a_metric_xyz"}
        prom.probe.side_effect = lambda expr, range_s=3600: (
            {"ok": True, "series": 1}
            if "not_a_metric" not in expr
            else {"ok": False, "error": "bad"}
        )
        prom_cls.return_value = prom
        result = generate(
            "test",
            _settings(),
            analyst_llm_turn=lambda m: _fake_analyst_turn(m),
            designer_llm_call=designer_call,
        )
    assert result["accepted"] is True
    assert calls["n"] == 2


def test_pipeline_stops_after_two_repairs():
    calls = {"n": 0}

    def designer_call(prompt):
        calls["n"] += 1
        return f"```js\n{BAD_PROGRAM}\n```", 5

    with patch("recon_dashboards.pipeline.Prom") as prom_cls:
        prom = MagicMock()
        prom.metric_names.return_value = {"not_a_metric_xyz"}
        prom.probe.return_value = {"ok": False, "error": "bad"}
        prom_cls.return_value = prom
        result = generate(
            "test",
            _settings(),
            analyst_llm_turn=lambda m: _fake_analyst_turn(m),
            designer_llm_call=designer_call,
        )
    assert result["accepted"] is False
    assert calls["n"] == 3