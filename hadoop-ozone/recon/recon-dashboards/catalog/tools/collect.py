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
"""Phase 2, step 1: read metric names and types from Prometheus and write one batch file per family.

Usage: collect.py [--prom http://localhost:9090] [--repo REPO_ROOT] [--max-per-batch 120]
Writes catalog/work/{metrics.json,summary.txt,batches/*.json}. Standard library only.
"""
import argparse
import collections
import json
import os
import re
import subprocess
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CATALOG = os.path.dirname(HERE)
WORK = os.path.join(CATALOG, "work")
REPO = None

# Prometheus' own series, not Ozone metrics.
PROMETHEUS_OWN = re.compile(r"^(up|scrape_.*)$")
UUID = re.compile(r"[0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12}")
PEER = re.compile(r"(ratis_grpc_log_appender_)(?:om|scm|dn)?\d+_")
# MutableRate / MutableQuantiles suffixes that expand one Hadoop metric into several series.
STAT_SUFFIX = re.compile(
    r"_(num_ops|i_num_ops|avg_time|stdev_time|i_min_time|i_max_time|min_time|max_time)$"
    r"|(\d+s\d+th_percentile_\w+)$")


def get(url):
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)["data"]


def normalize(name):
    name = UUID.sub("<uuid>", name)
    name = re.sub(r"_\d{13}(?=_|$)", "_<ts>", name)
    name = PEER.sub(r"\1<peer>_", name)
    return name


def split_stat(name, rate_bases=None):
    """Split off a rate/quantile suffix. A bare *_num_ops counter is only a stat if its base has *_avg_time too."""
    m = STAT_SUFFIX.search(name)
    if not m:
        return name, ""
    base = name[:m.start()]
    if rate_bases is not None and m.group(1) and base not in rate_bases:
        return name, ""
    return base, (m.group(1) or m.group(2))


def rocksdb_template(names):
    """rocksdb_<db>[_<cf>]_<stat> -> template, using the stats of om_db as the vocabulary."""
    stats = {n[len("rocksdb_om_db_"):] for n in names if n.startswith("rocksdb_om_db_")}
    dbs = collections.defaultdict(set)
    out = {}
    for n in names:
        toks = n[len("rocksdb_"):].split("_")
        for k in range(1, 14):
            rest = "_".join(toks[k:])
            if rest in stats:
                dbs["_".join(toks[:k])].add(n)
                out[n] = "rocksdb_<db>_" + rest
                break
    return out, sorted(dbs)


ROCKS_HIST = ("average", "max", "median", "percentile95", "percentile99", "standarddeviation")


def rocksdb_histograms(norms):
    """Bases that have the six RocksDB histogram series, e.g. rocksdb_<db>_db_get_micros_{average,max,...}."""
    have = collections.defaultdict(set)
    for n in norms:
        for h in ROCKS_HIST:
            if n.endswith("_" + h):
                have[n[:-len(h) - 1]].add(h)
    return {b for b, hs in have.items() if {"average", "median", "percentile99"} <= hs}


def family_of(norm):
    toks = norm.split("_")
    if norm.startswith("rocksdb_"):
        return "rocksdb"
    if toks[0].startswith("rpcdetailed"):
        return "rpcdetailed"
    if toks[0] in ("rpc", "grpc"):
        return toks[0]
    return "_".join(toks[:2])


def metric_source_files(repo):
    """The Java files that define metrics (found once; searching the whole repo per family is too slow)."""
    out = subprocess.run(
        ["grep", "-rlE", "--include=*.java", r"@Metrics\(|implements .*MetricsSource|MetricsRegistry|Interns\.info",
         os.path.join(repo, "hadoop-hdds"), os.path.join(repo, "hadoop-ozone"),
         "--exclude-dir=target", "--exclude-dir=test", "--exclude-dir=integration-test",
         "--exclude-dir=integration-test-recon", "--exclude-dir=node_modules", "--exclude-dir=libsrc"],
        capture_output=True, text=True, timeout=600).stdout
    return [p for p in out.splitlines() if "/src/test/" not in p and "/target/" not in p]


# Families whose automatic hints are wrong or whose source is in a library (paths relative to the repo root).
LIB = "hadoop-ozone/recon/recon-dashboards/catalog/work/libsrc"
OVERRIDES = {
    "storage_container": ["hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerMetrics.java"],
    "jvm_metrics": [LIB + "/hadoop/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/source/JvmMetrics.java"],
    "rpc": [LIB + "/hadoop"],
    "rpcdetailed": [LIB + "/hadoop"],
    "ugi_metrics": [LIB + "/hadoop"],
    "metrics_system": [LIB + "/hadoop"],
}
LIBRARY_SOURCES = {"ratis": LIB + "/ratis", "hadoop": LIB + "/hadoop"}


def source_hints(family, files):
    if family in OVERRIDES:
        return OVERRIDES[family]
    toks = family.split("_")
    camels = {"".join(t.capitalize() for t in toks[:k]) for k in (2, 3) if len(toks) >= k}
    camels.add("".join(t.capitalize() for t in toks))
    camels = {c.lower() for c in camels if len(c) >= 6}
    hits = collections.Counter()
    for p in files:
        try:
            text = open(p, errors="ignore").read().lower()
        except OSError:
            continue
        for c in camels:
            n = text.count(c) + (20 if c in os.path.basename(p).lower() else 0)
            if n:
                hits[p] += n
    return [os.path.relpath(p, REPO) for p, _ in hits.most_common(8)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prom", default="http://localhost:9090")
    ap.add_argument("--repo", default=os.path.abspath(os.path.join(CATALOG, "../../../..")))
    ap.add_argument("--max-per-batch", type=int, default=120)
    a = ap.parse_args()

    names = sorted(n for n in get(a.prom + "/api/v1/label/__name__/values") if not PROMETHEUS_OWN.match(n))
    meta = get(a.prom + "/api/v1/metadata")
    types = {n: (meta[n][0]["type"] if n in meta else "unknown") for n in names}

    rdb, db_names = rocksdb_template(names)
    # base metric -> {stat_suffix: type}; plus raw names seen, for traceability
    metrics = collections.OrderedDict()
    unmatched_rocksdb = []
    hist = rocksdb_histograms(rdb.values())
    norms = [rdb.get(n) or normalize(n) for n in names]
    rate_bases = {n[:-len("_avg_time")] for n in norms if n.endswith("_avg_time")}
    rate_bases |= {STAT_SUFFIX.sub("", n) for n in norms if re.search(r"\d+s\d+th_percentile_", n)}
    for n in names:
        if n.startswith("rocksdb_") and n not in rdb:
            unmatched_rocksdb.append(n)
        norm = rdb.get(n) or normalize(n)
        base, stat = split_stat(norm, rate_bases)
        if n in rdb:
            for h in ROCKS_HIST:
                if norm.endswith("_" + h) and norm[:-len(h) - 1] in hist:
                    base, stat = norm[:-len(h) - 1], h
        m = metrics.setdefault(base, {"base": base, "family": family_of(norm), "stats": {}, "count": 0})
        m["stats"].setdefault(stat or "(self)", types[n])
        m["count"] += 1

    os.makedirs(os.path.join(WORK, "batches"), exist_ok=True)
    for f in os.listdir(os.path.join(WORK, "batches")):
        os.remove(os.path.join(WORK, "batches", f))
    json.dump({"names": len(names), "metrics": list(metrics.values()), "rocksdb_dbs": db_names,
               "unmatched_rocksdb": unmatched_rocksdb}, open(os.path.join(WORK, "metrics.json"), "w"), indent=1)

    global REPO
    REPO = a.repo
    files = metric_source_files(a.repo)
    print("metric source files:", len(files))
    fams = collections.defaultdict(list)
    for m in metrics.values():
        fams[m["family"]].append(m)

    batches = []
    small, small_cap = [], a.max_per_batch // 2
    for fam, ms in sorted(fams.items()):
        ms.sort(key=lambda m: m["base"])
        if len(ms) < 20:
            small.append((fam, ms))
            continue
        chunks = [ms[i:i + a.max_per_batch] for i in range(0, len(ms), a.max_per_batch)]
        hints = {fam: source_hints(fam, files)}
        for i, ch in enumerate(chunks, 1):
            bid = fam if len(chunks) == 1 else "%s-%d" % (fam, i)
            batches.append({"id": bid, "families": [fam], "source_hints": hints, "library_sources": LIBRARY_SOURCES, "metrics": ch})
    cur, cur_n, n_misc = [], 0, 0
    for fam, ms in small + [(None, [])]:
        if fam is None or cur_n + len(ms) > small_cap:
            if cur:
                n_misc += 1
                batches.append({"id": "misc-%02d" % n_misc, "families": [f for f, _ in cur],
                                "source_hints": {f: source_hints(f, files) for f, _ in cur},
                                "library_sources": LIBRARY_SOURCES,
                                "metrics": [m for _, mm in cur for m in mm]})
            cur, cur_n = [], 0
        if fam is not None:
            cur.append((fam, ms))
            cur_n += len(ms)
    for b in batches:
        json.dump(b, open(os.path.join(WORK, "batches", b["id"] + ".json"), "w"), indent=1)

    with open(os.path.join(WORK, "summary.txt"), "w") as s:
        s.write("prometheus names: %d (excluding Prometheus' own series)\n" % len(names))
        s.write("unique metric entries after templates: %d\n" % len(metrics))
        s.write("rocksdb databases found: %d\n" % len(db_names))
        s.write("unmatched rocksdb names: %d\n" % len(unmatched_rocksdb))
        s.write("batches: %d\n\n" % len(batches))
        for b in batches:
            s.write("%-22s %4d metrics  families=%s\n" % (b["id"], len(b["metrics"]), ",".join(b["families"])[:90]))
    print(open(os.path.join(WORK, "summary.txt")).read())


if __name__ == "__main__":
    main()
