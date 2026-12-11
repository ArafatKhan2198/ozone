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

from recon_dashboards.sandbox import run_designer_program


def test_sdk_variable_display_label():
    prog = """
const d = dashboard({ title: "T", time: "1h" });
d.variable("datanode", { metric: "m", label: "instance" });
return d.build();
"""
    out = run_designer_program(prog, {})
    assert "definition" in out
    v = out["definition"]["variables"][0]
    assert v["label"] == "Datanode"
    assert v["query"]["label"] == "instance"

    prog_title = """
const d = dashboard({ title: "T", time: "1h" });
d.variable("datanode", { metric: "m", label: "instance", title: "DataNode" });
return d.build();
"""
    out2 = run_designer_program(prog_title, {})
    assert out2["definition"]["variables"][0]["label"] == "DataNode"


def test_sdk_builds_timeseries():
    prog = """
const d = dashboard({ title: "T", description: "d", time: "1h" });
d.section("S").timeseries({
  title: "Ops",
  description: "plain",
  unit: "ops",
  width: 12,
  queries: [q("up", "x")]
});
return d.build();
"""
    out = run_designer_program(prog, {})
    assert "definition" in out
    p = out["definition"]["sections"][0]["panels"][0]
    assert p["type"] == "timeseries"
    assert p["id"] == "p1"


def test_sdk_bad_unit():
    prog = """
const d = dashboard({ title: "T", time: "1h" });
d.section("S").stat({ title: "x", unit: "bogus", query: q("up") });
return d.build();
"""
    out = run_designer_program(prog, {})
    assert "error" in out


def test_sdk_html_title():
    prog = """
const d = dashboard({ title: "<script>", time: "1h" });
return d.build();
"""
    out = run_designer_program(prog, {})
    assert "error" in out


def test_sdk_fetch_undefined():
    from pathlib import Path
    from quickjs_rs import Runtime

    sdk = (Path(__file__).resolve().parents[1] / "recon_dashboards" / "sdk.js").read_text()
    ctx = Runtime().new_context()
    ctx.eval(sdk)
    assert ctx.eval("(function(){ return typeof fetch; })()") == "undefined"


def test_sdk_infinite_loop_times_out():
    prog = "while(true){} return 1;"
    out = run_designer_program(prog, {}, timeout_s=0.3)
    assert "error" in out


def test_sdk_require_undefined():
    from pathlib import Path
    from quickjs_rs import Runtime

    sdk = (Path(__file__).resolve().parents[1] / "recon_dashboards" / "sdk.js").read_text()
    ctx = Runtime().new_context()
    ctx.eval(sdk)
    assert ctx.eval("(function(){ return typeof require; })()") == "undefined"