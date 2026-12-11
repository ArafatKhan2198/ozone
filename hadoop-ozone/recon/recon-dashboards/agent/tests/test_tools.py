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

from pathlib import Path

import pytest

from recon_dashboards.bundle import Bundle
from recon_dashboards.config import Settings
from recon_dashboards.dossier import new_dossier
from recon_dashboards.prom import Prom
from recon_dashboards.tools import ToolContext, _substitute_vars


def test_substitute_vars():
    expr = 'rate(m{instance=~"$datanode"}[$__rate_interval])'
    out = _substitute_vars(expr, {"datanode": ["dn1"]})
    assert "dn1" in out
    assert "$" not in out


def test_read_page_refuses_escape():
    bundle = Bundle(Settings().bundle_dir)
    dossier = new_dossier("t")
    ctx = ToolContext(Prom("http://127.0.0.1:9"), bundle, dossier)
    r = ctx.read_page("../../etc/passwd")
    assert "error" in r


def test_probe_records_dossier():
    bundle = Bundle(Settings().bundle_dir)
    dossier = new_dossier("t")
    prom = Prom("http://127.0.0.1:9", timeout_s=1.0)
    ctx = ToolContext(prom, bundle, dossier)
    r = ctx.probe("up", 60)
    assert "error" in r or "ok" in r
    assert "up" in dossier["probes"] or "error" in r


@pytest.mark.prom
def test_probe_live():
    prom = Prom("http://localhost:9090", timeout_s=5.0)
    try:
        prom.metric_names()
    except Exception:
        pytest.skip("prometheus down")
    bundle = Bundle(Path(__file__).resolve().parents[2] / "catalog" / "okf")
    dossier = new_dossier("t")
    ctx = ToolContext(prom, bundle, dossier)
    r = ctx.probe("up")
    assert r.get("ok") is True