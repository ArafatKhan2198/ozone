<!---
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

# Phase 2: Metric catalog

Status: DONE except the RocksDB review (section 9), 2026-12-10. Branch: `recon-dashboards`.
Parent design: [../DESIGN.md](../DESIGN.md), section 8.

**Who does what**

- Claude Code: wrote the scripts, runs the Sonnet batches, validates, merges and reviews.
- Cursor: not needed for this phase. The scripts are small and the batches have to run from Claude Code.
- The user decides when the catalog is good enough (section 8).
- Nobody commits until the user agrees. The catalog files stay out of git, like the Code Mode notes.

## 1. Goal

One file of facts about every Ozone metric that exists on the `ozone-ha` cluster: what it means, its unit, whether it is
part of another metric, and how to chart it correctly. The Phase 3 agent searches this file instead of guessing.

Prometheus gives only the name and the type (`counter`, `gauge`, `summary`). Ozone's `PrometheusMetricsSink` writes
`# TYPE` lines and no `# HELP`, so the meaning has to come from the code.

## 2. What was measured (2026-12-10, `ozone-ha` with 3 DataNodes)

| Fact | Value |
|---|---|
| Metric names in Prometheus (excluding `up`, `scrape_*`) | 9,094 |
| Types | 4,604 counter, 4,419 gauge, 35 summary |
| Names with a description (`# HELP`) | 0, apart from 150 imported from Ratis (Dropwizard) |
| RocksDB statistics, repeated for each of 57 databases | about 6,500 of the names |
| Unique metrics after folding templates | **2,411** |
| Batches | **36** (29 families and 7 `misc-*` batches of small families) |

How names are folded (`tools/collect.py`):

- RocksDB: `rocksdb_<db>_<stat>`. One entry per statistic, not per database. 57 databases found. A RocksDB histogram
  (`average`, `max`, `median`, `percentile95`, `percentile99`, `standarddeviation`) is one entry.
- Instance parts in names become `<uuid>`, `<ts>` (snapshot id) and `<peer>`.
- Hadoop rate stats (`_num_ops`, `_avg_time`, `_i_min_time`, `_i_max_time`, ...) and quantile suffixes
  (`ns60s99th_percentile_time`) are folded into one entry for the base metric. The `stats` field keeps which series exist.
- A lone `_num_ops` counter stays its own metric. It is folded only when the same base has an `_avg_time`.

## 3. Entry format

One YAML entry per metric. Fixed by [../catalog/BATCH_PROMPT.md](../catalog/BATCH_PROMPT.md) and checked by `tools/validate.py`.

```yaml
storage_container_metrics_num_local_get_block:
  meaning: Number of get_block ops served over the short-circuit local path. Incremented in Receiver for each local request.
  unit: ops                     # ops bytes ns us ms s count percent ratio bool state other
  kind: counter                 # counter gauge rate quantiles unknown
  subset_of: storage_container_metrics_num_get_block
  related: [storage_container_metrics_num_get_block]
  usage: rate()/increase() per node; sum across nodes.
  source: Receiver.java:197; ContainerMetrics.java:117 (name built at run time)
  confidence: high              # high = read declaration and update code; medium = one of them; low = name only
  # added by merge.py: family, stats (suffix -> Prometheus type), count, reviewed (false until the review pass)
```

`stats.yaml` holds the fixed meaning of the Hadoop suffixes (checked in the Hadoop `MutableStat` source). Batches
don't re-derive them.

## 4. Steps

| # | Step | Tool | Who |
|---|---|---|---|
| 1 | Read names and types from Prometheus, fold templates, group into families, add source-file hints | `tools/collect.py` | script |
| 2 | Download the Ratis 3.3.1 and Hadoop 3.4.3 metrics classes, because RPC, JVM and Ratis metrics come from those libraries, not from Ozone | `work/libsrc/` | done once |
| 3 | Pilot: 3 batches, read real token use and check quality | Sonnet subagents | Claude Code |
| 4 | Run the other 33 batches | Sonnet subagents, in waves | Claude Code |
| 5 | Check every output against its batch (all bases present, allowed values, valid YAML) | `tools/validate.py` | script |
| 6 | Re-run any batch that fails, with the validator's errors | Sonnet subagent | Claude Code |
| 7 | Independent review of the families the POC uses, against the code, in a separate pass | section 6 | Claude Code |
| 8 | Merge into `catalog/metrics/*.yaml`, `INDEX.json`, `stats.yaml` | `tools/merge.py` | script |

Run the scripts with `uv run --with pyyaml tools/validate.py` and `uv run --with pyyaml tools/merge.py`. `collect.py` needs only Python 3.

## 5. Pilot result (step 3)

Sonnet subagents, one batch each, about 2 minutes each.

| Batch | Metrics | Tokens | High / medium / low |
|---|---|---|---|
| `storage_container` | 116 | 102k | 64 / 49 / 3 |
| `rocksdb-1` | 120 | 98k | 0 / 120 / 0 |
| `ratis_server` | 74 | 95k | 19 / 53 / 2 |

About 100k tokens per batch, so about 3.3M tokens for the other 33. That matches the estimate of 3 to 5M.
The agent tool has no effort setting, so batches ran at Sonnet's default effort.

The HDDS-18024 case is right: `num_local_get_block` is marked `subset_of: num_get_block`, with the line where
`Receiver` increments it. I checked three claims against the code and all held:

- `Receiver.java:197` increments the local counter.
- `HddsDispatcher.java:244-249,913` counts an op before it is processed, so failed ops are included.
- One latency path records milliseconds (`HddsDispatcher.java:936-937`), another nanoseconds (line 408), for the same metric.

Problems found and fixed during the pilot:

- A lone counter named `*_num_ops` was treated as a rate stat. Fixed in `collect.py`.
- Subagents cannot run `validate.py` (no PyYAML in their shell), so they report a YAML check they could not do.
  `validate.py` is the check.

## 6. Review pass (step 7)

The writer must not be the only checker.

- Scope: the families a dashboard for the HDDS-18024 request needs first (`storage_container`, `csm_metrics`,
  `container_client`, `datanode_queue`, `volume_*`, `ratis_*`), then `om_*`, `scm_*`, `s3_gateway`.
- A separate Sonnet pass per family gets only the entries and the source files, and is told to try to disprove each
  `meaning`, `unit`, `kind`, `subset_of` and `usage`. It writes `reviewed: true` or a `review_note` with the correction.
- Entries with `confidence: low` are listed in `catalog/LOW_CONFIDENCE.md` for a human look.
- Claude Code spot-checks at least 10 entries per reviewed family against the code, and records the count here.

## 7. Open points the batches reported

These are findings about Ozone, not catalog bugs. They stay in the catalog as notes in `meaning` or `usage`.

- `container_client_metrics_*` latency quantiles have no caller anywhere in the repo, so they should stay empty.
- Several metrics are registered as counters but are decremented, so `kind: gauge`.
- A latency metric mixes units on different code paths (see section 5).
- The `cpu_*` JVM metrics are not in Hadoop 3.4.3 `JvmMetrics`. Their source is unknown.

## 8. Done when

1. Every batch has an output that passes `validate.py`.
2. `merge.py` ran without errors. `INDEX.json` has one line per unique metric (2,411 expected; the number can change if the cluster has more metrics).
3. Every metric name on the cluster resolves to an entry: a script checks that each Prometheus name folds to a base in `INDEX.json`. Zero unmatched.
4. The review pass is done for the families in section 6, and the counts are written in section 9.
5. The user has looked at the HDDS-18024 entries and the low-confidence list.

## 9. Results log (2026-12-10)

| Item | Result |
|---|---|
| Prometheus names / unique metrics | 9,094 / 2,411 |
| Batches written and valid | 36 of 36 (`validate.py`, also with `--final` on the merged files) |
| Names without an entry | 0 (`tools/coverage.py`) |
| References (`subset_of`, `related`) that point nowhere | 0 |
| Entries by confidence (high / medium / low) | 1,262 / 1,120 / 29 |
| Entries reviewed by an independent pass | 1,720 of 2,411 |
| Entries with a review note (corrected or flagged) | 531 |
| Tokens, writing the catalog | about 3.5M (36 batches, 70k to 146k each) |
| Tokens, review pass | about 3M (29 review batches) |

**What the review found.** About a quarter of the entries it examined needed a correction. The fixes that change what a chart shows:

- Ratis and Dropwizard timers are exported in **seconds**, not nanoseconds. Confirmed on live data, fixed in 26 entries.
- Metrics that never update (always 0): 51 `event_queue` series, 6 `datanode_queue` gauges, 20 `csm_metrics` latencies, the `scm_metrics_*container_report_*` series, PutObjectAcl success. They are marked "do not chart".
- Counters that Prometheus types as gauges, and the reverse (`kind` corrected in many entries).
- About 60 write-path counters in OM said "sum across OMs". Every OM applies them through Ratis, so a sum triples the value in HA. They now say max or one OM.
- 42 SCM entries said "only the leader has live values". Live check: scm1, scm2, scm3 and Recon report identical values. Fixed.
- Byte counters for GetBlock and PutBlock count the serialized metadata size, not data size.
- `hsync_latency` times only the OM step. One latency path records ms and another ns for the same metric (`latency_ns_read_block`).
- HDDS-18024 relationship is right: `num_local_get_block` is a subset of `num_get_block`.

**Still open**

- The 7 RocksDB batches (about 625 entries) are not reviewed. Their meanings come from RocksDB documentation and are capped at medium. Review costs about 0.7M tokens.
- 4 entries marked `unresolved` (the reviewer could not decide): `rpcdetailed_new_proxy`, `ugi_metrics_get_groups`, `ratis_server_retryCacheHitCount`, `ratis_server_retryCacheMissCount`. The two `ratis_server_follower_entry_latency*` entries are reviewed but flagged: the code name has "append" in it and the exposed name does not.
- 29 low-confidence entries are listed in `catalog/LOW_CONFIDENCE.md`.
- Many `source` line numbers in `replication_manager` are wrong. The file names are right.
- The "only the leader SCM reports" advice in `replication_manager` (59 entries) comes from code reading; it could not be tested live because the cluster is idle and every value is 0. Re-check after the HDDS-18024 load test.
- Some `usage` text says "only the leader runs this" for OM services (`deleting_service`, `key_lifecycle`). It is plausible from the code but has not been tested live.
- Agent tool had no effort setting. All work ran at Sonnet's default effort.

**Files** (all under `hadoop-ozone/recon/recon-dashboards/catalog/`): `metrics/*.yaml` (36 files, the source of truth), `INDEX.json`, `stats.yaml`,
`LOW_CONFIDENCE.md`, `tools/` (`collect.py`, `validate.py`, `merge.py`, `coverage.py`), `BATCH_PROMPT.md`, `REVIEW_PROMPT.md`, `work/` (scratch).
`merge.py` refuses to overwrite `metrics/` unless `--force`, because the review edited it in place.
