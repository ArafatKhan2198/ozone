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

from recon_dashboards.definition import example_definition, validate_schema


def test_example_passes_schema():
    assert validate_schema(example_definition()) == []


def test_broken_definitions_fail():
    base = example_definition()
    cases = [
        ("wrong version", lambda d: d.update({"version": 2})),
        ("title too long", lambda d: d.update({"title": "x" * 101})),
        ("bad variable", lambda d: d["variables"][0].pop("query")),
        ("unknown repeatBy", lambda d: d["sections"][0]["panels"][0].update({"repeatBy": "nope"})),
        ("html title", lambda d: d["sections"][0]["panels"][0].update({"title": "<b>x</b>"})),
        ("bad unit", lambda d: d["sections"][0]["panels"][0].update({"unit": "widgets"})),
        ("too many queries", lambda d: d["sections"][0]["panels"][0].update(
            {"queries": [{"expr": "a"}] * 7})),
        ("missing sections", lambda d: d.pop("sections")),
        ("bad note kind", lambda d: d.update({"notes": [{"kind": "bogus", "text": "t"}]})),
        ("onClick bad var", lambda d: d["sections"][0]["panels"][0].update(
            {"onClick": {"setVariable": "missing", "fromLabel": "instance"}})),
    ]
    for name, mut in cases:
        d = copy.deepcopy(base)
        mut(d)
        errs = validate_schema(d)
        assert errs, name