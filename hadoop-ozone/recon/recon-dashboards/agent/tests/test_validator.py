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

import copy
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from recon_dashboards.bundle import Bundle
from recon_dashboards.definition import example_definition
from recon_dashboards.prom import Prom
from recon_dashboards.validator import validate


def _prom(names):
    p = MagicMock(spec=Prom)
    p.metric_names.return_value = set(names)
    p.probe.return_value = {"ok": True, "series": 2, "all_zero": False}
    return p


def _bundle(never=None):
    b = MagicMock(spec=Bundle)
    b.never_update = set(never or [])
    b.catalog_entry.return_value = {"kind": "counter", "unit": "ops", "usage": "rate()"}
    return b


def _panel(expr, **kw):
    base = copy.deepcopy(example_definition())
    p = base["sections"][0]["panels"][0]
    p["queries"][0]["expr"] = expr
    p.update(kw)
    base["sections"][0]["panels"] = [p]
    return base


def test_substitute_doubles_backslashes_in_instance():
    from recon_dashboards.validator import _substitute

    out = _substitute('up{instance=~"$dn"}', {"dn": ["ozone-ha-datanode-1:9882"]})
    assert "ozone\\\\-ha\\\\-datanode\\\\-1:9882" in out


def test_rule2_missing_metric():
    d = _panel("rate(not_a_real_metric_xyz[1m])")
    probs = validate(d, _prom(["up"]), _bundle())
    assert any(x["rule"] == "2" for x in probs)


def test_rule5_rate_on_avg_time():
    d = _panel("rate(foo_avg_time[1m])")
    probs = validate(d, _prom(["foo_avg_time"]), _bundle())
    assert any(x["rule"] == "5" for x in probs)


def test_rule7_short_window():
    d = _panel("rate(up[30s])")
    probs = validate(d, _prom(["up"]), _bundle())
    assert any(x["rule"] == "7" for x in probs)


def test_rule10_never_update():
    d = _panel("rate(storage_container_metrics_bytes_echo[1m])")
    probs = validate(d, _prom(["storage_container_metrics_bytes_echo"]), _bundle(["storage_container_metrics_bytes_echo"]))
    assert any(x["rule"] == "10" for x in probs)


def test_rule1_schema_unknown_var():
    d = example_definition()
    d["sections"][0]["panels"][0]["queries"][0]["expr"] = 'up{instance=~"$nope"}'
    probs = validate(d, _prom(["up"]), _bundle())
    assert any(x["rule"] == "1" for x in probs)


def test_rule4_rate_on_gauge():
    b = _bundle()
    b.catalog_entry.return_value = {"kind": "gauge", "unit": "short", "usage": "as is"}
    d = _panel("rate(my_gauge[1m])")
    probs = validate(d, _prom(["my_gauge"]), b)
    assert any(x["rule"] == "4" for x in probs)


def test_rule6_avg_percentile():
    m = "rpc_60s99th_percentile_latency"
    d = _panel(f"avg({m})")
    probs = validate(d, _prom([m]), _bundle())
    assert any(x["rule"] == "6" for x in probs)


def test_rule8_too_many_series():
    prom = _prom(["up"])
    prom.probe.return_value = {"ok": True, "series": 100}
    d = _panel("up")
    probs = validate(d, prom, _bundle())
    assert any(x["rule"] == "8" for x in probs)


def test_rule9_catch_all():
    d = _panel('{__name__=~".+"}')
    probs = validate(d, _prom(["up"]), _bundle())
    assert any(x["rule"] in ("9", "1") for x in probs)


def test_rule11_unit_mismatch():
    b = _bundle()
    b.catalog_entry.return_value = {"kind": "counter", "unit": "bytes", "usage": "rate()"}
    d = _panel("rate(byte_counter[1m])")
    d["sections"][0]["panels"][0]["unit"] = "ops"
    probs = validate(d, _prom(["byte_counter"]), b)
    assert any(x["rule"] == "11" for x in probs)


def test_rule12_html():
    d = example_definition()
    d["sections"][0]["panels"][0]["title"] = "<script>"
    probs = validate(d, _prom(["storage_container_metrics_num_local_get_block"]), Bundle(Path(__file__).resolve().parents[2] / "catalog" / "okf"))
    assert any(x["rule"] == "12" for x in probs)


@pytest.mark.prom
def test_rule3_live_probe():
    prom = Prom("http://localhost:9090", timeout_s=5.0)
    try:
        prom.metric_names()
    except Exception:
        pytest.skip("prometheus down")
    bundle = Bundle(Path(__file__).resolve().parents[2] / "catalog" / "okf")
    d = _panel("absent(nonexistent_metric_totally[1m])")
    probs = validate(d, prom, bundle)
    assert any(x["rule"] in ("2", "3") for x in probs)