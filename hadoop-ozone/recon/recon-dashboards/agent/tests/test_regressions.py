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

from recon_dashboards.config import Settings
from recon_dashboards.pipeline import generate_stream
from recon_dashboards.sandbox import run_analyst_eval, run_designer_program


def test_runaway_recursion_is_reported_not_raised():
    out = run_designer_program("function f(){return f()+1}; return f()", {})
    assert "error" in out


def test_program_must_return_a_definition():
    out = run_designer_program("return 'hello'", {})
    assert "return d.build()" in out["error"]


def test_endless_loop_is_interrupted():
    assert "error" in run_analyst_eval("while(true){}", {}, timeout_s=1.0)


def test_stream_reports_failure_as_error_event(monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("gateway down")

    monkeypatch.setattr("recon_dashboards.pipeline.generate", boom)
    events = [json.loads(x) for x in generate_stream("x", Settings(gateway_api_key="secret-key"))]
    assert events[-1]["event"] == "error"
    assert "secret-key" not in json.dumps(events)


def test_weighted_average_formula_is_not_a_rule_5_violation():
    from recon_dashboards import validator as v

    expr = "sum(rate(x_num_ops[1m]) * x_avg_time) / sum(rate(x_num_ops[1m]))"
    assert not any(v.TIME_FORBIDDEN.search(a) for a in v._call_args(expr, v._RATE_CALL))
    assert any(v.TIME_FORBIDDEN.search(a) for a in v._call_args("rate(x_avg_time[1m])", v._RATE_CALL))


def test_avg_of_percentile_only_inside_the_aggregation():
    from recon_dashboards import validator as v

    ok = "max by (instance) (a_60s99th_percentile_ns) / avg(b_num_ops)"
    bad = "avg by (instance) (a_60s99th_percentile_ns)"
    pc = lambda e: any(v.PERCENTILE_IN_EXPR.search(a) for a in v._call_args(e, v._AGG_CALL))
    assert not pc(ok) and pc(bad)


def test_metric_names_look_inside_range_selectors_and_skip_functions():
    from recon_dashboards.validator import _metric_names_in_expr

    assert _metric_names_in_expr("clamp_min(sum(rate(a_num_ops[1m])), 1)") == ["a_num_ops"]
    assert _metric_names_in_expr("max_over_time(rate(a_num_ops[1m])[10m:1m])") == ["a_num_ops"]
    assert _metric_names_in_expr("histogram_quantile(0.9, sum by (le) (rate(x_bucket[5m])))") == ["x_bucket"]
