#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Phase 2 check: every metric name in Prometheus folds to a metric in catalog/INDEX.json.

Usage: collect-style read of Prometheus, no pyyaml needed: python3 tools/coverage.py [--prom URL]
Prints names that have no catalog entry (the catalog is stale if there are any) and exits 1 if so.
"""
import argparse
import json
import os
import re
import sys

import collect

CATALOG = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prom", default="http://localhost:9090")
    a = ap.parse_args()
    index = json.load(open(os.path.join(CATALOG, "INDEX.json")))
    names = sorted(n for n in collect.get(a.prom + "/api/v1/label/__name__/values") if not collect.PROMETHEUS_OWN.match(n))
    rdb, _ = collect.rocksdb_template(names)
    norms = {n: rdb.get(n) or collect.normalize(n) for n in names}
    hist = collect.rocksdb_histograms(rdb.values())
    rate_bases = {v[:-len("_avg_time")] for v in norms.values() if v.endswith("_avg_time")}
    rate_bases |= {collect.STAT_SUFFIX.sub("", v) for v in norms.values() if re.search(r"\d+s\d+th_percentile_", v)}
    missing = []
    for n in names:
        base, _stat = collect.split_stat(norms[n], rate_bases)
        if n in rdb:
            for h in collect.ROCKS_HIST:
                if norms[n].endswith("_" + h) and norms[n][:-len(h) - 1] in hist:
                    base = norms[n][:-len(h) - 1]
        if base not in index:
            missing.append(n)
    print("prometheus names: %d, catalog metrics: %d, names without an entry: %d" % (len(names), len(index), len(missing)))
    for n in missing[:30]:
        print("  " + n)
    sys.exit(1 if missing else 0)


if __name__ == "__main__":
    main()
