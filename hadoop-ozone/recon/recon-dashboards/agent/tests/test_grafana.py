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

from recon_dashboards.definition import example_definition
from recon_dashboards.grafana import definition_to_grafana


def test_grafana_export():
    g = definition_to_grafana(example_definition())
    assert g["title"] == "DataNode read path"
    assert len(g["templating"]["list"]) == 1
    panels = [p for p in g["panels"] if p["type"] != "row"]
    assert panels[0]["type"] == "timeseries"
    assert panels[0]["fieldConfig"]["defaults"]["unit"] == "ops"
    assert panels[0]["targets"][0]["expr"]
    assert any("onClick" in str(p.get("links", [])) or p.get("links") for p in panels)