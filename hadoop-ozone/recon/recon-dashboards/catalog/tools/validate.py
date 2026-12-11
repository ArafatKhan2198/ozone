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
"""Phase 2: check batch outputs against their batch files.

Usage: uv run --with pyyaml tools/validate.py [--final] [batch-id ...]   (--final checks catalog/metrics instead of work/entries)   (no ids = every batch that has an output)
Exit code 1 if any batch fails. Prints one line per batch and the problems below it.
"""
import json
import os
import sys

import yaml

HERE = os.path.dirname(os.path.abspath(__file__))
CATALOG = os.path.dirname(HERE)
BATCHES = os.path.join(CATALOG, "work", "batches")
ENTRIES = os.path.join(CATALOG, "metrics" if "--final" in sys.argv else "work/entries")
sys.argv = [a for a in sys.argv if a != "--final"]

UNITS = {"ops", "bytes", "ns", "us", "ms", "s", "count", "percent", "ratio", "bool", "state", "other"}
KINDS = {"counter", "gauge", "rate", "quantiles", "unknown"}
CONF = {"high", "medium", "low"}
FIELDS = ["meaning", "unit", "kind", "subset_of", "related", "usage", "source", "confidence"]
RATE_ONLY = {"num_ops", "avg_time", "i_num_ops", "i_min_time", "i_max_time", "min_time", "max_time", "stdev_time"}


def check(bid):
    bf = os.path.join(BATCHES, bid + ".json")
    of = os.path.join(ENTRIES, bid + ".yaml")
    batch = json.load(open(bf))
    problems = []
    try:
        data = yaml.safe_load(open(of))
    except Exception as e:  # noqa: BLE001
        return ["not valid YAML: %s" % str(e).splitlines()[0]], {}
    if not isinstance(data, dict):
        return ["top level is not a mapping"], {}
    want = [m["base"] for m in batch["metrics"]]
    for b in want:
        if b not in data:
            problems.append("missing entry: " + b)
    for b in data:
        if b not in want:
            problems.append("unexpected entry: " + b)
    by_base = {m["base"]: m for m in batch["metrics"]}
    for b, e in data.items():
        if not isinstance(e, dict):
            problems.append("%s: entry is not a mapping" % b)
            continue
        for f in FIELDS:
            if f not in e:
                problems.append("%s: missing field %s" % (b, f))
        if e.get("unit") not in UNITS:
            problems.append("%s: bad unit %r" % (b, e.get("unit")))
        if e.get("kind") not in KINDS:
            problems.append("%s: bad kind %r" % (b, e.get("kind")))
        if e.get("confidence") not in CONF:
            problems.append("%s: bad confidence %r" % (b, e.get("confidence")))
        if not str(e.get("meaning", "")).strip() or not str(e.get("usage", "")).strip():
            problems.append("%s: empty meaning or usage" % b)
        if not isinstance(e.get("related"), list):
            problems.append("%s: related must be a list" % b)
        if e.get("confidence") == "high" and str(e.get("source", "unknown")).startswith("unknown"):
            problems.append("%s: high confidence with unknown source" % b)
        stats = by_base.get(b, {}).get("stats", {})
        has_rate_stats = any(s in RATE_ONLY for s in stats)
        has_quantiles = any("th_percentile" in s for s in stats)
        if has_rate_stats and e.get("kind") not in ("rate", "unknown") and not (has_quantiles and e.get("kind") == "quantiles"):
            problems.append("%s: has num_ops/avg_time stats but kind is %r" % (b, e.get("kind")))
        usage = str(e.get("usage", "")).lower()
        if "avg_time" in str(b) and "rate(" in usage and "never" not in usage and "not" not in usage:
            problems.append("%s: usage seems to rate() an avg_time" % b)
    return problems, data


def main():
    ids = sys.argv[1:] or sorted(f[:-5] for f in os.listdir(ENTRIES) if f.endswith(".yaml")) \
        if os.path.isdir(ENTRIES) else []
    bad = 0
    for bid in ids:
        if not os.path.exists(os.path.join(ENTRIES, bid + ".yaml")):
            print("%-45s MISSING OUTPUT" % bid)
            bad += 1
            continue
        problems, data = check(bid)
        conf = {c: sum(1 for e in data.values() if isinstance(e, dict) and e.get("confidence") == c) for c in CONF}
        print("%-45s %s  %d entries (high %d, medium %d, low %d)" % (
            bid, "FAIL" if problems else "ok  ", len(data), conf["high"], conf["medium"], conf["low"]))
        for p in problems[:15]:
            print("    " + p)
        if len(problems) > 15:
            print("    ... %d more" % (len(problems) - 15))
        bad += bool(problems)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
