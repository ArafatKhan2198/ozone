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
"""Phase 2b: build the OKF bundle catalog/okf/ from catalog/metrics/*.yaml and catalog/okf_src/, and check it.

Usage (needs pyyaml):
  uv run --with pyyaml tools/okf.py build [--prom http://localhost:9090]
  uv run --with pyyaml tools/okf.py check [--prom http://localhost:9090] [--no-prom]
"""
import argparse
import collections
import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.parse
import urllib.request

import yaml

import collect

CATALOG = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(CATALOG, "okf_src")
OUT = os.path.join(CATALOG, "okf")
COMMIT = "a36867e6b1f1c2b68a2ea83ba3a30f967769b074"
BUDGET = 16000  # hard limit in tokens (characters / 4); pages above SOFT_BUDGET only warn
SOFT_BUDGET = 8000
SERVICES = {"datanode": "DataNode", "om": "OM", "scm": "SCM", "s3g": "S3 Gateway", "recon": "Recon"}
SECTIONS = ["DataNode", "OM", "SCM", "S3 Gateway", "Recon", "Shared"]
SECTION_TITLE = {"DataNode": "DataNode metric groups", "OM": "OM metric groups", "SCM": "SCM metric groups",
                 "S3 Gateway": "S3 Gateway metric groups", "Recon": "Recon metric groups",
                 "Shared": "Metric groups shared by every service"}
RDB_PROPS = ["base_level", "block_cache_capacity", "block_cache_pinned_usage", "block_cache_usage",
             "compaction_pending", "cur_size_active_mem_table", "cur_size_all_mem_tables", "estimate_num_keys",
             "estimate_pending_compaction_bytes", "estimate_table_readers_mem", "live_sst_files_size",
             "mem_table_flush_pending", "num_immutable_mem_table", "size_all_mem_tables", "num_files_at_level0", "size_at_level0"]
EVENT_STATS = ["done", "dropped", "failed", "long_execution", "long_wait_in_queue", "queued", "scheduled"]
S3_RE = re.compile(r"^s3_gateway_metrics_(.+?)_(success|failure)(_latency_ns(?:\d+s_num_ops)?)?$")
EVENT_RE = re.compile(r"^event_queue_(.+_event_handler|.+?)_(%s)$" % "|".join(EVENT_STATS))
NEVER_RE = re.compile(r"do not chart|always 0|stays 0|never updated|expected to stay 0", re.I)
YAML_DUMP = dict(sort_keys=False, default_flow_style=False, allow_unicode=True, width=10000)


def tok(text):
    return len(text) // 4


def load_catalog():
    es = {}
    for f in sorted(glob.glob(os.path.join(CATALOG, "metrics", "*.yaml"))):
        es.update(yaml.safe_load(open(f)))
    fam = collections.OrderedDict()
    for k in sorted(es):
        fam.setdefault(es[k]["family"], collections.OrderedDict())[k] = es[k]
    return es, fam


def _as_text(x):
    if isinstance(x, dict):  # an unquoted "Foo: bar" bullet parses as a mapping
        return ", ".join("%s: %s" % kv for kv in x.items())
    return str(x)


NOTE_KEYS = {"title", "description", "tags", "aliases", "overview", "use_for", "not", "prefer", "never_update",
             "examples", "see_also", "pages", "generated_by", "generated_at", "verified"}


def load_notes(group):
    p = os.path.join(SRC, "groups", group + ".yaml")
    if not os.path.exists(p):
        return {}
    n = yaml.safe_load(open(p))
    for k in ("use_for", "prefer", "aliases", "tags", "see_also", "never_update"):
        if n.get(k):
            n[k] = [_as_text(x) for x in n[k]]
    unknown = set(n) - NOTE_KEYS
    if unknown:
        print("warning: %s has unknown note keys %s" % (group, sorted(unknown)), file=sys.stderr)
    return n


def load_meta():
    p = os.path.join(SRC, "meta.yaml")
    return yaml.safe_load(open(p)) if os.path.exists(p) else {}


def fm_text(d):
    return "---\n" + yaml.safe_dump(json.loads(json.dumps(d)), **YAML_DUMP) + "---\n"


def split_fm(text):
    m = re.match(r"---\n(.*?)\n---\n(.*)", text, re.S)
    return (yaml.safe_load(m.group(1)) or {}, m.group(2)) if m else ({}, text)


def cell(s):
    return str(s if s is not None else "").replace("|", "\\|").replace("\n", " ").strip()


# ---------------------------------------------------------------- services (from Prometheus, cached)

def services_by_family(prom, index_keys, fam_of_key):
    cache = os.path.join(CATALOG, "work", "okf_services.json")
    if prom:
        try:
            q = urllib.parse.urlencode({"match[]": '{__name__=~".+"}'})
            series = collect.get(prom + "/api/v1/series?" + q)
            names = sorted({s["__name__"] for s in series if not collect.PROMETHEUS_OWN.match(s["__name__"])})
            rdb, _ = collect.rocksdb_template(names)
            norms = {n: rdb.get(n) or collect.normalize(n) for n in names}
            hist = collect.rocksdb_histograms(rdb.values())
            rate_bases = {v[:-len("_avg_time")] for v in norms.values() if v.endswith("_avg_time")}
            rate_bases |= {collect.STAT_SUFFIX.sub("", v) for v in norms.values() if re.search(r"\d+s\d+th_percentile_", v)}
            base_of = {}
            for n in names:
                base, _ = collect.split_stat(norms[n], rate_bases)
                if n in rdb:
                    for h in collect.ROCKS_HIST:
                        if norms[n].endswith("_" + h) and norms[n][:-len(h) - 1] in hist:
                            base = norms[n][:-len(h) - 1]
                base_of[n] = base
            comps = collections.defaultdict(set)
            for s in series:
                b = base_of.get(s["__name__"])
                if b in fam_of_key and s.get("component"):
                    comps[fam_of_key[b]].add(s["component"])
            out = {f: sorted(c) for f, c in comps.items()}
            json.dump(out, open(cache, "w"), indent=1, sort_keys=True)
            return out
        except Exception as e:  # prometheus down: fall back to the cache
            print("warning: prometheus not used (%s); reading %s" % (e, cache), file=sys.stderr)
    return json.load(open(cache)) if os.path.exists(cache) else {}


def section_of(comps):
    if not comps:
        return "Shared"
    if len(comps) == 1:
        return SERVICES[comps[0]]
    if set(comps) == {"scm", "recon"}:
        return "SCM"
    return "Shared"


# ---------------------------------------------------------------- sources

_basenames = None


def source_url(ref):
    global _basenames
    ref = ref.strip()
    m = re.match(r"(.+?\.java)(?::(\d+))?", ref)
    if not m:
        return None
    path, line = m.group(1), m.group(2)
    frag = "#L" + line if line else ""
    if "work/libsrc/ratis/" in path:
        return "https://github.com/apache/ratis/blob/ratis-3.3.1/" + path.split("libsrc/ratis/")[1] + frag
    if "work/libsrc/hadoop/" in path:
        return "https://github.com/apache/hadoop/blob/rel/release-3.4.3/" + path.split("libsrc/hadoop/")[1] + frag
    if path.startswith("hadoop-"):
        return "https://github.com/apache/ozone/blob/%s/%s%s" % (COMMIT, path, frag)
    if _basenames is None:
        out = subprocess.run(["git", "ls-files", "--full-name", "*.java"], capture_output=True, text=True,
                             cwd=os.path.abspath(os.path.join(CATALOG, "../../../.."))).stdout.split()
        _basenames = collections.defaultdict(list)
        for p in out:
            _basenames[os.path.basename(p)].append(p)
    hits = _basenames.get(os.path.basename(path), [])
    return None if len(hits) != 1 else "https://github.com/apache/ozone/blob/%s/%s%s" % (COMMIT, hits[0], frag)


def source_refs(entry):
    s = entry.get("source") or ""
    return re.findall(r"[\w./-]+\.java(?::\d+(?:-\d+)?)?", s)


def short_source(entry):
    refs = source_refs(entry)
    return os.path.basename(refs[0]) if refs else ""


def group_sources(entries):
    cnt = collections.Counter()
    for e in entries.values():
        for r in set(re.sub(r":\d.*$", "", x) for x in source_refs(e)):
            cnt[r] += 1
    out = []
    for path, _ in sorted(cnt.items(), key=lambda x: (-x[1], x[0]))[:8]:
        url = source_url(path)
        if url:
            out.append({"id": os.path.basename(path)[:-5], "resource": url, "title": os.path.basename(path)})
    seen = collections.Counter()
    for o in out:
        seen[o["id"]] += 1
        if seen[o["id"]] > 1:
            o["id"] = "%s-%d" % (o["id"], seen[o["id"]])
    return out


# ---------------------------------------------------------------- row rendering

def series_text(stats):
    keys = [k for k in (stats or {}) if k != "(self)"]
    if not keys:
        return "-"
    pct = collections.defaultdict(list)
    plain = []
    for k in keys:
        m = re.match(r"(\d+)s(\d+)th_percentile_(\w+)", k)
        if m:
            pct[m.group(1) + "s"].append(m.group(2))
        else:
            plain.append(k)
    parts = list(plain)
    for iv, nn in pct.items():
        parts.append("percentiles %s: %s" % (iv, ",".join(sorted(nn, key=int))))
    return ", ".join(parts)


def trust_text(e):
    if str(e.get("review_note", "")).startswith("unresolved"):
        return "unresolved"
    if e.get("reviewed"):
        return "reviewed"
    return "unreviewed (%s)" % e.get("confidence", "?")


def meaning_text(e):
    m = e.get("meaning") or ""
    if e.get("subset_of") and e["subset_of"] not in m:
        m += " Part of `%s`." % e["subset_of"]
    return m


def normal_row(k, e):
    return "| `%s` | %s | %s | %s | %s | %s | %s | %s |" % (
        k, e.get("kind", ""), e.get("unit", ""), cell(series_text(e.get("stats"))), cell(meaning_text(e)),
        cell(e.get("usage")), trust_text(e), cell(short_source(e)))


ROW_HEAD = ("| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |\n"
            "|---|---|---|---|---|---|---|---|")


def compact_rocksdb(entries):
    """-> (head, rows, covered keys). One row per property with the tables it exists for."""
    by = collections.defaultdict(list)
    pat = re.compile(r"^rocksdb_<db>_(.+)_(%s)$" % "|".join(RDB_PROPS))
    for k, e in entries.items():
        m = pat.match(k)
        if m:
            by[m.group(2)].append((m.group(1), k, e))
    rows, covered = [], set()
    for prop, items in sorted(by.items()):
        if len(items) < 3:
            continue
        items.sort()
        kinds = collections.Counter((e.get("kind"), e.get("unit")) for _, _, e in items)
        (kind, unit), _ = kinds.most_common(1)[0]
        cf0, k0, e0 = next((i for i in items if (i[2].get("kind"), i[2].get("unit")) == (kind, unit)), items[0])
        meaning = re.sub(re.escape(cf0), "<table>", meaning_text(e0), flags=re.I)
        usage = re.sub(re.escape(cf0), "<table>", e0.get("usage") or "", flags=re.I)
        trusts = sorted({trust_text(e) for _, _, e in items})
        tabs = ", ".join(c if (e.get("kind"), e.get("unit")) == (kind, unit) else "%s (%s, %s)" % (c, e.get("kind"), e.get("unit"))
                         for c, _, e in items)
        rows.append("| `rocksdb_<db>_<table>_%s` | %s | %s | %s | %s | %s | %s | %s |" % (
            prop, kind, unit, cell(series_text(e0.get("stats"))), cell(meaning), cell(usage), ", ".join(trusts), tabs))
        covered.update(k for _, k, _ in items)
    odd = collections.defaultdict(list)
    pat2 = re.compile(r"^rocksdb_(?!<db>)(.+)_(%s)$" % "|".join(RDB_PROPS))
    for k, e in entries.items():
        m = pat2.match(k)
        if m:
            odd[m.group(2)].append((m.group(1), k, e))
    for prop, items in sorted(odd.items()):
        if len(items) < 3:
            continue
        items.sort()
        e0 = items[0][2]
        trusts = sorted({trust_text(e) for _, _, e in items})
        rows.append("| `rocksdb_<instance>_%s` | %s | %s | %s | %s | %s | %s | %s |" % (
            prop, e0.get("kind"), e0.get("unit"), cell(series_text(e0.get("stats"))),
            cell("Same property as above, for RocksDB instances whose name is not templated (Recon and DataNode container databases). Example: " + meaning_text(e0)),
            cell(e0.get("usage")), ", ".join(trusts), ", ".join(c for c, _, _ in items)))
        covered.update(k for _, k, _ in items)
    head = ("| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Tables or instances |\n"
            "|---|---|---|---|---|---|---|---|")
    return head, rows, covered


def compact_events(entries):
    pairs = collections.OrderedDict()
    for k, e in entries.items():
        m = EVENT_RE.match(k)
        if m:
            pairs.setdefault(m.group(1), {})[m.group(2)] = (k, e)
    if len(pairs) < 3:
        return None, [], set(), []
    first = next(iter(pairs.values()))
    legend = ["* `%s`: %s" % (s, cell(first[s][1].get("meaning"))) for s in EVENT_STATS if s in first]
    head = "| Event and handler (replace `<pair>`) | Stats present | Never update |\n|---|---|---|"
    rows, covered = [], set()
    for pair, stats in pairs.items():
        keys = {s: kk for s, (kk, _) in stats.items()}
        nu = sum(1 for kk in keys.values() if NEVER_RE.search((entries[kk].get("usage") or "") + (entries[kk].get("meaning") or "")))
        rows.append("| `%s` | %s | %s |" % (pair, ", ".join(s for s in EVENT_STATS if s in stats),
                                           "all" if nu == len(keys) else ("none" if nu == 0 else "%d of %d" % (nu, len(keys)))))
        covered.update(keys.values())
    return head, rows, covered, ["Metric names are `event_queue_<pair>_<stat>`. Meaning of each stat (example from the first pair):"] + legend


def compact_s3(entries):
    ops = collections.OrderedDict()
    for k, e in entries.items():
        m = S3_RE.match(k)
        if m:
            ops.setdefault(m.group(1), {})[(m.group(2), m.group(3) or "")] = (k, e)
    if len(ops) < 3:
        return None, [], set(), []
    first_op = next(iter(ops))
    first = ops[first_op]
    legend = ["* `s3_gateway_metrics_<operation>_success` and `_failure`: %s" %
              cell(first.get(("success", ""), (None, {}))[1].get("meaning")),
              "* `..._success_latency_ns` and `..._failure_latency_ns`: %s" %
              cell(first.get(("success", "_latency_ns"), (None, {}))[1].get("meaning"))]
    head = "| Operation | Success | Failure | Success latency | Failure latency |\n|---|---|---|---|---|"
    rows, covered = [], set()
    for op, d in ops.items():
        def has(a, b):
            extra = [kk for (x, y), (kk, _) in d.items() if x == a and y.startswith(b) and y != b and b]
            return "yes" if (a, b) in d else ("-" if not extra else "num_ops only")
        rows.append("| `%s` | %s | %s | %s | %s |" % (op, has("success", ""), has("failure", ""),
                                                       has("success", "_latency_ns"), has("failure", "_latency_ns")))
        covered.update(kk for kk, _ in d.values())
    return head, rows, covered, ["Metric names are `s3_gateway_metrics_<operation>_<column>`. Meaning (example for `%s`):" % first_op] + legend


# ---------------------------------------------------------------- group page

def metrics_body(entries, g):
    """-> (markdown for the Metrics section, registry key -> True for covered keys)."""
    covered, parts = set(), []
    comp = None
    if g == "rocksdb":
        comp = compact_rocksdb(entries)
        head, rows, cov = comp
        legend = ["Per-table properties exist for every RocksDB table (column family). `<db>` is the RocksDB instance "
                  "(for example `om_db`, `scm_db`); `<table>` is the lowercase table name."]
    elif g == "event_queue":
        head, rows, cov, legend = compact_events(entries)
    elif g == "s3_gateway":
        head, rows, cov, legend = compact_s3(entries)
    else:
        head, rows, cov, legend = None, [], set(), []
    if rows:
        parts += legend + ["", head] + rows + [""]
        covered |= cov
    rest = {k: e for k, e in entries.items() if k not in covered}
    if rest:
        parts += [ROW_HEAD] + [normal_row(k, e) for k, e in rest.items()]
        covered |= set(rest)
    return "\n".join(parts), covered


def group_page(g, entries, notes, section, comps, meta, extra_see=None, title_suffix="", subpage_info=None,
               metric_subset=None):
    n = len(entries)
    reviewed = sum(1 for e in entries.values() if e.get("reviewed"))
    low = sum(1 for e in entries.values() if e.get("confidence") == "low")
    unres = sum(1 for e in entries.values() if str(e.get("review_note", "")).startswith("unresolved"))
    never = [k for k in notes.get("never_update", []) if k in entries]
    never_set = set(never)
    fm = collections.OrderedDict()
    fm["type"] = "Ozone Metric Group"
    fm["title"] = (notes.get("title") or g.replace("_", " ")) + title_suffix
    fm["description"] = notes.get("description") or "Metrics of the %s group." % g.replace("_", " ")
    fm["tags"] = notes.get("tags") or [g]
    fm["x-ozone-group"] = g
    fm["x-ozone-services"] = comps
    fm["x-ozone-prefixes"] = common_prefixes(list(entries))
    fm["x-ozone-aliases"] = notes.get("aliases") or []
    fm["x-ozone-metrics"] = n
    fm["x-ozone-review"] = {"reviewed": reviewed, "low_confidence": low, "unresolved": unres, "never_update": len(never)}
    if notes.get("not"):
        fm["x-ozone-not"] = notes["not"]
    if notes.get("prefer"):
        fm["x-ozone-prefer"] = notes["prefer"]
    fm["status"] = "draft" if reviewed * 2 < n else "stable"
    fm["generated"] = {"by": notes.get("generated_by") or meta.get("generated_by", "claude-code/claude-sonnet-4-6"),
                       "at": notes.get("generated_at") or meta.get("generated_at", "2026-12-10T00:00:00Z")}
    ver = notes.get("verified") or meta.get("groups_verified")
    if ver:
        fm["verified"] = ver
    srcs = group_sources(entries)
    if srcs:
        fm["sources"] = srcs
    body = ["# Overview", "", (notes.get("overview") or "Metrics of the `%s` group." % g).strip(), ""]
    if notes.get("use_for"):
        body += ["# Use for"] + ["* " + x for x in notes["use_for"]] + [""]
    warn = []
    for t in notes.get("not", []) or []:
        warn.append("* Not: %s. Why: %s. Instead: %s." % (t["term"], t["why"], t["instead"]))
    for p in notes.get("prefer", []) or []:
        warn.append("* Prefer: " + p)
    if warn:
        body += ["# Watch out"] + warn + [""]
    if subpage_info:
        body += ["# Pages", ""] + subpage_info + [""]
    mt, covered = metrics_body(entries, g) if entries else ("", set())
    if entries:
        body += ["# Metrics", "", mt, ""]
    if never:
        body += ["# Never update", "", "These exist in Prometheus but nothing updates them. Do not chart them.", "",
                 "| Metric | Why |", "|---|---|"]
        for k in sorted(never):
            e = entries[k]
            body.append("| `%s` | %s |" % (k, cell(e.get("meaning") or e.get("usage"))))
        body.append("")
    if notes.get("examples"):
        body += ["# Examples", ""]
        for ex in notes["examples"]:
            body += ["* %s%s" % (ex["title"], " (unit `%s`)" % ex["unit"] if ex.get("unit") else ""), "",
                     "```promql", ex["expr"].strip(), "```", ""]
    see = list(extra_see or [])
    if see:
        body += ["# See also"] + ["* [%s](%s) - %s" % x for x in see] + [""]
    if srcs:
        body += ["# Sources", ""] + ["* [%s](%s)" % (s["title"], s["resource"]) for s in srcs] + [""]
    return fm_text(fm) + "\n" + "\n".join(body).rstrip() + "\n", covered


def common_prefixes(keys):
    c = collections.Counter()
    for k in keys:
        t = k.split("_")
        c["_".join(t[:3]) + "_" if len(t) > 3 else k] += 1
    top = [p for p, _ in c.most_common(3)]
    return sorted(top)


# ---------------------------------------------------------------- build

def build(prom):
    es, fam = load_catalog()
    meta = load_meta()
    fam_of_key = {k: e["family"] for k, e in es.items()}
    comps_of = services_by_family(prom, set(es), fam_of_key)
    if os.path.exists(OUT):
        shutil.rmtree(OUT)
    for d in ("metrics", "topics", "references"):
        os.makedirs(os.path.join(OUT, d))
    notes = {g: load_notes(g) for g in fam}
    topics = {}
    for f in sorted(glob.glob(os.path.join(SRC, "topics", "*.md"))):
        fm, body = split_fm(open(f).read())
        if "generated" not in fm:
            fm["generated"] = {"by": meta.get("generated_by", "claude-code/claude-sonnet-4-6"), "at": meta.get("generated_at")}
        if not fm.get("verified"):
            fm.pop("verified", None)
        if meta.get("topics_verified") and "verified" not in fm:
            fm["verified"] = meta["topics_verified"]
        topics[os.path.basename(f)[:-3]] = fm
        open(os.path.join(OUT, "topics", os.path.basename(f)), "w").write(fm_text(fm) + body)
    group_title = {g: notes[g].get("title") or g.replace("_", " ") for g in fam}
    group_path = {}
    for g in fam:
        group_path[g] = "metrics/%s/overview.md" % g if notes[g].get("pages") else "metrics/%s.md" % g
    # cross-group links
    cross = {g: collections.Counter() for g in fam}
    for k, e in es.items():
        for r in [e.get("subset_of")] + list(e.get("related") or []):
            if r in es and es[r]["family"] != e["family"]:
                cross[e["family"]][es[r]["family"]] += 1
    back = collections.defaultdict(list)
    for t, fm in topics.items():
        gs = fm.get("x-ozone-groups") or {}
        for lst in (gs.get("primary") or [], gs.get("secondary") or []):
            for g in lst:
                back[g].append(t)
    registry, sizes = {}, {}
    section_of_group = {g: section_of(comps_of.get(g, [])) for g in fam}

    def rel(frm_dir, to):
        return os.path.relpath(os.path.join(OUT, to), os.path.join(OUT, frm_dir))

    for g, entries in fam.items():
        nt = notes[g]
        d = os.path.dirname(group_path[g])
        see = []
        seen = set()
        for s in nt.get("see_also") or []:
            if s.startswith("topics/"):
                t = s.split("/", 1)[1]
                if t in topics:
                    see.append((topics[t].get("title", t), rel(d, "topics/%s.md" % t), "topic"))
            elif s in fam and s != g and s not in seen:
                see.append((group_title[s], rel(d, group_path[s]), "related group")); seen.add(s)
        for s, c in cross[g].most_common(5):
            if s not in seen and s != g:
                see.append((group_title[s], rel(d, group_path[s]), "linked by %d metrics (related or subset)" % c)); seen.add(s)
        for t in back[g]:
            see.append((topics[t].get("title", t), rel(d, "topics/%s.md" % t), "topic"))
        comps = comps_of.get(g, [])
        pages = nt.get("pages")
        if not pages:
            text, cov = group_page(g, entries, nt, section_of_group[g], comps, meta, see)
            path = group_path[g]
            open(os.path.join(OUT, path), "w").write(text)
            sizes[path] = tok(text)
            for k in cov:
                registry[k] = path
        else:
            os.makedirs(os.path.join(OUT, "metrics", g))
            remaining = collections.OrderedDict(entries)
            sub_lines, subs = [], []
            for p in pages:
                rx = re.compile(p["match"])
                take = collections.OrderedDict()
                for k, e in list(remaining.items()):
                    after = k[len("rocksdb_<db>_"):] if k.startswith("rocksdb_<db>_") else k
                    if rx.search(after):
                        take[k] = e
                for k in take:
                    remaining.pop(k)
                subs.append((p, take))
            if remaining:
                subs.append(({"name": "other", "title": "Other %s metrics" % group_title[g],
                              "description": "Metrics of the group that no other page covers."}, remaining))
            for p, take in subs:
                if not take:
                    continue
                path = "metrics/%s/%s.md" % (g, p["name"])
                sn = dict(nt)
                sn.update({"title": p["title"], "description": p["description"], "overview": p["description"],
                           "use_for": [], "not": [], "prefer": [], "examples": [], "pages": None,
                           "never_update": nt.get("never_update", [])})
                text, cov = group_page(g, take, sn, section_of_group[g], comps, meta,
                                       [(group_title[g] + " overview", "overview.md", "group overview")])
                open(os.path.join(OUT, path), "w").write(text)
                sizes[path] = tok(text)
                for k in cov:
                    registry[k] = path
                sub_lines.append("* [%s](%s.md) - %s (%d metrics)" % (p["title"], p["name"], p["description"], len(take)))
            text, _ = group_page(g, {}, nt, section_of_group[g], comps, meta, see, subpage_info=sub_lines)
            fmx, bx = split_fm(text)
            fmx["x-ozone-metrics"] = len(entries)
            fmx["x-ozone-review"] = {"reviewed": sum(1 for e in entries.values() if e.get("reviewed")),
                                     "low_confidence": sum(1 for e in entries.values() if e.get("confidence") == "low"),
                                     "unresolved": 0, "never_update": len([k for k in nt.get("never_update", []) if k in entries])}
            rv = fmx["x-ozone-review"]["reviewed"]
            fmx["status"] = "draft" if rv * 2 < len(entries) else "stable"
            fmx.pop("sources", None)
            text = fm_text(fmx) + "\n" + bx
            open(os.path.join(OUT, group_path[g]), "w").write(text)
            sizes[group_path[g]] = tok(text)
            idx = ["# Pages", "", "* [%s](overview.md) - %s" % (group_title[g], nt.get("description", ""))] + [
                l for l in sub_lines]
            open(os.path.join(OUT, "metrics", g, "index.md"), "w").write("\n".join(idx) + "\n")
    # references
    for f in sorted(glob.glob(os.path.join(SRC, "references", "*.md"))):
        shutil.copy(f, os.path.join(OUT, "references", os.path.basename(f)))
    write_hadoop_stats(meta)
    # indexes
    write_indexes(fam, notes, group_title, group_path, section_of_group, comps_of, topics, es, registry, meta)
    if os.path.exists(os.path.join(SRC, "log.md")):
        shutil.copy(os.path.join(SRC, "log.md"), os.path.join(OUT, "log.md"))
    json.dump(dict(sorted(registry.items())), open(os.path.join(OUT, "metric-pages.json"), "w"), indent=1)
    missing = set(es) - set(registry)
    print("built %d groups, %d topics, %d metrics mapped, %d unmapped" % (len(fam), len(topics), len(registry), len(missing)))
    for p, t in sorted(sizes.items(), key=lambda x: -x[1])[:5]:
        print("  largest page: %s ~%d tokens" % (p, t))


def write_hadoop_stats(meta):
    st = yaml.safe_load(open(os.path.join(CATALOG, "stats.yaml")))
    fm = {"type": "Reference", "title": "Hadoop metric suffixes (num_ops, avg_time, percentiles)",
          "description": "What the suffixes of Hadoop MutableStat and MutableQuantiles series mean and how to chart them.",
          "tags": ["rules", "hadoop", "latency"],
          "x-ozone-aliases": ["num_ops", "avg_time", "percentile", "i_min_time", "stdev_time", "quantiles"],
          "generated": {"by": meta.get("generated_by", "claude-code/claude-sonnet-4-6"),
                        "at": meta.get("generated_at", "2026-12-10T00:00:00Z")},
          "status": "stable", "sources": [{"id": "hadoop-metrics2", "resource": "https://github.com/apache/hadoop/tree/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/lib",
                                          "title": "Hadoop metrics2 lib (3.4.3)"}]}
    if meta.get("groups_verified"):
        fm["verified"] = meta["groups_verified"]
    lines = ["# Suffixes", "", "A Hadoop rate metric `foo` shows up in Prometheus as several series.", "",
             "| Suffix | Type | Meaning |", "|---|---|---|"]
    for s, v in st["suffixes"].items():
        lines.append("| `%s` | %s | %s |" % (s, v["type"], cell(v["meaning"])))
    open(os.path.join(OUT, "references", "hadoop-stats.md"), "w").write(fm_text(fm) + "\n" + "\n".join(lines) + "\n")


def short_desc(d, n=150):
    d = d.strip().rstrip(".")
    if len(d) <= n:
        return d
    cut = d[:n].rsplit(" ", 1)[0]
    return cut.rstrip(",;:")


def trust_label(entries):
    n = len(entries)
    r = sum(1 for e in entries.values() if e.get("reviewed"))
    return "reviewed" if r == n else ("draft (not reviewed)" if r * 2 < n else "partly reviewed")


def write_indexes(fam, notes, group_title, group_path, section_of_group, comps_of, topics, es, registry, meta):
    lines = []
    fm = {"okf_version": "0.3", "title": "Apache Ozone metrics in Prometheus",
          "description": "What each Ozone metric in Prometheus means and how to chart it correctly. Use it to choose metrics and write PromQL for Ozone dashboards.",
          "license": "Apache-2.0", "x-ozone-commit": COMMIT, "x-ozone-metrics": len(es), "x-ozone-groups": len(fam)}
    lines += ["# Start here", ""]
    refs = {}
    for f in sorted(glob.glob(os.path.join(OUT, "references", "*.md"))):
        rfm, _ = split_fm(open(f).read())
        refs[os.path.basename(f)] = rfm
    for name in ("how-to-use.md", "charting-rules.md"):
        if name in refs:
            lines.append("* [%s](references/%s) - %s" % (refs[name].get("title", name), name, refs[name].get("description", "")))
    lines += ["", "# Topics", ""]
    for t, tfm in sorted(topics.items(), key=lambda x: x[1].get("title", x[0])):
        gs = tfm.get("x-ozone-groups") or {}
        opens = ", ".join((gs.get("primary") or []) + (gs.get("secondary") or []))
        al = ", ".join((tfm.get("x-ozone-aliases") or [])[:8])
        lines.append("* [%s](topics/%s.md) - %s. Words: %s. Opens: %s." % (tfm.get("title", t), t, short_desc(tfm.get("description", "")), al, opens))
    sec = collections.defaultdict(list)
    for g in fam:
        sec[section_of_group[g]].append(g)
    for s in SECTIONS:
        if not sec[s]:
            continue
        lines += ["", "# " + SECTION_TITLE[s], ""]
        for g in sorted(sec[s], key=lambda x: group_title[x].lower()):
            nt = notes[g]
            al = ", ".join((nt.get("aliases") or [])[:8])
            never = len([k for k in nt.get("never_update", []) if k in fam[g]])
            pref = common_prefixes(list(fam[g]))[0]
            line = "* [%s](%s) - %s. Words: %s. %d metrics, %s." % (
                group_title[g], group_path[g] if not notes[g].get("pages") else "metrics/%s/index.md" % g,
                short_desc(nt.get("description") or "Metrics of the %s group." % g), al, len(fam[g]), trust_label(fam[g]))
            if never:
                line += " %d never update." % never
            line += " Prefix `%s`." % pref
            lines.append(line)
    lines += ["", "# References", ""]
    for name, rfm in sorted(refs.items()):
        if name not in ("how-to-use.md", "charting-rules.md"):
            lines.append("* [%s](references/%s) - %s" % (rfm.get("title", name), name, rfm.get("description", "")))
    open(os.path.join(OUT, "index.md"), "w").write(fm_text(fm) + "\n" + "\n".join(lines) + "\n")
    # plain indexes
    ml = []
    for s in SECTIONS:
        if sec[s]:
            ml += ["# " + SECTION_TITLE[s], ""]
            ml += ["* [%s](%s) - %s" % (group_title[g], group_path[g].replace("metrics/", "", 1) if not notes[g].get("pages") else "%s/index.md" % g,
                                        notes[g].get("description") or "Metrics of the %s group." % g)
                   for g in sorted(sec[s], key=lambda x: group_title[x].lower())] + [""]
    open(os.path.join(OUT, "metrics", "index.md"), "w").write("\n".join(ml))
    open(os.path.join(OUT, "topics", "index.md"), "w").write("# Topics\n\n" + "\n".join(
        "* [%s](%s.md) - %s" % (tfm.get("title", t), t, tfm.get("description", "")) for t, tfm in sorted(topics.items())) + "\n")
    open(os.path.join(OUT, "references", "index.md"), "w").write("# References\n\n" + "\n".join(
        "* [%s](%s) - %s" % (rfm.get("title", n), n, rfm.get("description", "")) for n, rfm in sorted(refs.items())) + "\n")


# ---------------------------------------------------------------- check

LINK_RE = re.compile(r"\]\(([^)\s]+)\)")
FENCE_RE = re.compile(r"```promql\n(.*?)\n```", re.S)


def all_md():
    return sorted(glob.glob(os.path.join(OUT, "**", "*.md"), recursive=True))


def check(prom, use_prom):
    problems, warns = [], []
    es, fam = load_catalog()
    if not os.path.exists(OUT):
        print("C0 no bundle: run build first")
        return 1
    reg = json.load(open(os.path.join(OUT, "metric-pages.json")))
    miss = sorted(set(es) - set(reg))
    if miss or set(reg) - set(es):
        problems.append("C1 %d catalog keys not mapped (first: %s), %d mapped keys unknown" % (len(miss), miss[:3], len(set(reg) - set(es))))
    for p in set(reg.values()):
        if not os.path.exists(os.path.join(OUT, p)):
            problems.append("C1 mapped page missing: " + p)
    for f in all_md():
        rp = os.path.relpath(f, OUT)
        text = open(f).read()
        budget = BUDGET
        if tok(text) > budget:
            problems.append("C2 %s is ~%d tokens (limit %d)" % (rp, tok(text), budget))
        elif tok(text) > SOFT_BUDGET:
            warns.append("C2 %s is ~%d tokens (soft budget %d)" % (rp, tok(text), SOFT_BUDGET))
        for t in LINK_RE.findall(text):
            if re.match(r"^(https?:|mailto:|#)", t):
                continue
            target = os.path.normpath(os.path.join(os.path.dirname(f), urllib.parse.unquote(t.split("#")[0])))
            if t.split("#")[0] and not os.path.exists(target):
                problems.append("C3 %s: broken link %s" % (rp, t))
        fm, _ = split_fm(text)
        gat = (fm.get("generated") or {}).get("at")
        for v in ([fm.get("verified")] if isinstance(fm.get("verified"), dict) else fm.get("verified") or []):
            if gat and str(v.get("at")) <= str(gat):
                problems.append("C8 %s: verified.at %s is not later than generated.at %s" % (rp, v.get("at"), gat))
    # C4 / C6 examples
    names = None
    if use_prom:
        try:
            names = set(collect.get(prom + "/api/v1/label/__name__/values"))
        except Exception as e:
            warns.append("prometheus not reachable (%s): C4 skipped" % e)
    seen = set()

    def run_query(q):
        end = int(__import__("time").time())
        u = prom + "/api/v1/query_range?" + urllib.parse.urlencode({"query": q, "start": end - 1800, "end": end, "step": 60})
        with urllib.request.urlopen(u, timeout=15) as r:
            return json.load(r)["data"]["result"]

    for f in all_md():
        for expr in FENCE_RE.findall(open(f).read()):
            if (f, expr) in seen:
                continue
            seen.add((f, expr))
            q = re.sub(r"\$__range", "30m", re.sub(r"\$__(?:rate_)?interval", "1m", expr))
            q = re.sub(r"\$\w+", ".*", q)
            if names is None:
                continue
            rp = os.path.relpath(f, OUT)
            try:
                parts = [q]
                try:
                    run_query(q)
                except urllib.error.HTTPError:
                    # several queries in one fence = several targets of one panel, one per line
                    parts = [l for l in q.splitlines() if l.strip()]
                    if len(parts) < 2:
                        raise
                for part in parts:
                    if not run_query(part):
                        problems.append("C4 %s: no data: %s" % (rp, part.replace("\n", " ")[:100]))
            except urllib.error.HTTPError as e:
                problems.append("C4 %s: query error %s: %s" % (rp, e.code, expr.replace("\n", " ")[:100]))
            except Exception as e:
                problems.append("C4 %s: %s" % (rp, e))
    # C6 metric names in topic tables exist
    known = set(es)
    if names is not None:
        known |= names
    suf = re.compile(r"_(num_ops|i_num_ops|avg_time|stdev_time|i_min_time|i_max_time|min_time|max_time)$|\\d+s\\d+th_percentile_\\w+$")
    for f in sorted(glob.glob(os.path.join(OUT, "topics", "*.md"))):
        text = open(f).read()
        for row in re.findall(r"^\\|[^\\n]*$", text, re.M):
            cells = row.split("|")
            if len(cells) < 4 or cells[1].strip().startswith(("You want", "---")):
                continue
            for t in re.findall(r"`([a-z][a-z0-9_]*_[a-z0-9_]*)`", cells[2]):
                if t not in known and suf.sub("", t) not in known and "<" not in t:
                    problems.append("C6 %s: unknown metric %s" % (os.path.relpath(f, OUT), t))
    # C5 root index format
    root = open(os.path.join(OUT, "index.md")).read()
    fm, body = split_fm(root)
    group_lines = [l for l in body.splitlines() if l.startswith("* [") and "metrics, " in l and "](topics/" not in l]
    topic_lines = [l for l in body.splitlines() if l.startswith("* [") and "](topics/" in l]
    if len(group_lines) != len(fam):
        problems.append("C5 root index has %d group lines, expected %d" % (len(group_lines), len(fam)))
    for l in group_lines + topic_lines:
        m = re.search(r"Words: (.*?)\. ", l)
        if not m or len([w for w in m.group(1).split(", ") if w]) > 8:
            problems.append("C5 bad or missing Words: " + l[:80])
    for l in topic_lines:
        for g in re.findall(r"Opens: (.*)\.$", l)[0].split(", ") if re.search(r"Opens: (.*)\.$", l) else []:
            if g not in fam:
                problems.append("C5 topic opens unknown group %s" % g)
    if tok(root) > BUDGET:
        problems.append("C2 root index ~%d tokens" % tok(root))
    # C7
    for g, entries in fam.items():
        nu = set(load_notes(g).get("never_update", []))
        for k, e in entries.items():
            if NEVER_RE.search(e.get("usage") or "") and k not in nu:
                warns.append("C7 %s: %s says do not chart but is not in never_update" % (g, k))
    for w in warns[:30]:
        print("warn: " + w)
    if len(warns) > 30:
        print("warn: ... %d more warnings" % (len(warns) - 30))
    for p in problems:
        print("FAIL " + p)
    print("%d problems, %d warnings" % (len(problems), len(warns)))
    return 1 if problems else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build", "check"])
    ap.add_argument("--prom", default="http://localhost:9090")
    ap.add_argument("--no-prom", action="store_true")
    a = ap.parse_args()
    if a.cmd == "build":
        build(None if a.no_prom else a.prom)
    else:
        sys.exit(check(a.prom, not a.no_prom))


if __name__ == "__main__":
    main()
