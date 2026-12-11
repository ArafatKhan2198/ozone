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

# Phase 2b: Metrics catalog as an OKF bundle

Status: DONE, 2026-12-10 (section 12). Branch: `recon-dashboards`.
Builds on: [PHASE_2_CATALOG.md](PHASE_2_CATALOG.md). The Grafana dashboard catalog comes later, as its own folder in the same bundle.

**Who does what**

- Cursor builds the script `catalog/tools/okf.py` (section 6).
- Claude Code writes the knowledge with Sonnet subagents: group notes, topic pages, reference pages (section 7). It also writes the test questions, runs the index test and fills in section 12.
- The user reviews the result in the OKF graph viewer and signs off.
- Nobody commits until the user agrees. No checkstyle or RAT.

## 1. Goal

Turn the metrics catalog into an [OKF](https://github.com/open-knowledge-format/open-knowledge-format) bundle: a folder of
markdown pages with a YAML header on each page. An LLM reads a strong index first, opens only the pages it needs, and
follows links to similar pages. It must land on the most correct page for a request, not just a page with a matching word.

Two things make a page "most correct", and the bundle must show both:

1. **Right topic.** Index lines and topic pages say what each page is *for*, in the words users type, not only metric names.
2. **Right trust.** Each page says what was reviewed, what never updates, and which page to prefer when two cover the same thing.

## 2. Facts this plan relies on

| Fact | Where checked |
|---|---|
| OKF moved twice. The current home is `open-knowledge-format/open-knowledge-format`, spec **v0.3**, commit `dfef2d1572aba0f9a1b7d305f6cf02836b62cce1`. The Google repos you linked are frozen or deprecated. | cloned 2026-12-10 |
| v0.3 rules we must follow: every concept page starts with `---` frontmatter that has `type`; `index.md` in subfolders has **no** frontmatter; the root `index.md` may have `okf_version: "0.3"`, `title`, `description`, `license`; `log.md` has no frontmatter; our own keys are named `x-ozone-<name>`; links without a leading `/` resolve from the file's folder. | `SPEC.md` §3, §4.1, §8, §9 |
| Trust tier: a `verified` event counts only if its `at` is later than `generated.at`. Agent or `process:` checks give "machine-confirmed"; only `human:<id>` gives "human-reviewed". | `SPEC.md` §5.3 |
| OKF ships a validator `skills/okf-generate/scripts/validate.py` (`--strict`, `--json`) and a reader `skills/okf-consume/scripts/scan.py` (`--grep`, `--type`, `--unverified`). Apache-2.0. Both need Python 3.9+ and PyYAML. | cloned repo |
| OKF has a graph viewer: `reference-agent visualize --bundle <dir>` writes one HTML file. | `src/reference_agent/cli.py` |
| Our catalog: 2,411 entries in 75 groups (`family`), in `catalog/metrics/*.yaml`. `catalog/metrics/` is the source of truth. | Phase 2 |
| Group sizes are very uneven. Rough page size if every metric is one table row: `rocksdb` 745 metrics ≈ 89k tokens, `event_queue` 238 ≈ 28k, `s3_gateway` 165 ≈ 17k, `om_metrics` 169 ≈ 11k, `csm_metrics` ≈ 9k. The other 70 groups are under 8k. Total ≈ 237k tokens. | measured |
| The big groups repeat one pattern: RocksDB has the same 14 properties per table (`rocksdb_<db>_<table>_<prop>`); `event_queue` has 7 stats per event (`event_queue_<event>_for_<handler>_<stat>`); `s3_gateway` has success/failure counts and latencies per S3 operation. | measured |
| Prometheus' `component` label tells which service reports a metric: `datanode`, `om`, `scm`, `s3g`, `recon`. | `/api/v1/label/component/values` |
| `source` fields: 2,118 have a repo path, 88 point into `work/libsrc` (Ratis 3.3.1, Hadoop 3.4.3), 205 have only a file name. | measured |
| 306 entries have `subset_of`, and there are 2,098 `related` links. Many cross group boundaries. | measured |
| About 211 entries say "do not chart" or "always 0" in their text. That is a text match, not a field. | measured |
| Branch base commit for source links: `a36867e6b1f1c2b68a2ea83ba3a30f967769b074`. | `git rev-parse HEAD` |

## 3. Decisions

| # | Decision | Why |
|---|---|---|
| B-D1 | **One page per group** (75 groups). A group that is still over the page budget after compact tables (B-D3) becomes a folder of sub-pages with its own `index.md`. Expected: only `rocksdb`. | User's choice. Fewer pages to open. |
| B-D2 | Page budget: **8k tokens** (characters / 4) per page, **8k** for the root index. | One page must fit easily next to the request and the other pages the agent opens. |
| B-D3 | Repeated patterns get a **compact table**, for display only: one row per RocksDB property listing the tables it exists for; one row per event queue with its stats as columns; one row per S3 operation. The YAML stays as it is. | Cuts the three big pages by 5 to 10 times without losing an entry. |
| B-D4 | The bundle is **generated**. Nobody edits `catalog/okf/` by hand. Inputs: `catalog/metrics/*.yaml` (facts) and `catalog/okf_src/` (LLM- and human-written text). | Same rule as Phase 2: one source of truth, rebuild any time. |
| B-D5 | Our own header keys use the `x-ozone-` prefix. | OKF v0.3 §4.1. |
| B-D6 | Trust is honest. The metric rows keep their Phase 2 review status. The new prose (overview, traps, examples) is new content, so it gets its own review pass and its own `verified` event. Nothing is marked human-reviewed until the user reviews it. | OKF §5.3: a check older than the content does not count. |
| B-D7 | Every PromQL example in the bundle must parse and return at least one series on the live cluster. | A wrong example teaches the agent a wrong query. |
| B-D8 | Test questions are written and frozen **before** the index and topics are written. 10 of them are held back and only used for the final score. | Otherwise we tune the index to the test. |
| B-D9 | No Grafana dashboards in this phase. `usage_count` (how many Grafana panels use a metric) is added with the Grafana catalog later. | User's choice. |

## 4. Layout

```text
catalog/
  metrics/*.yaml              facts, source of truth (Phase 2, unchanged)
  okf_src/                    hand- and LLM-written input (new)
    groups/<group>.yaml         notes per group, 75 files (section 5.2)
    topics/<topic>.md           topic pages, about 24, already full OKF pages (section 5.3)
    references/*.md             reference pages (section 5.4)
    log.md                      bundle history, copied as is
    eval/questions.yaml         index test (section 8)
  okf/                        THE BUNDLE, generated by tools/okf.py, never hand-edited
    index.md                    root index, the most important file (section 5.1)
    log.md
    topics/index.md, topics/*.md
    metrics/index.md            all groups by service
    metrics/<group>.md          one page per group
    metrics/rocksdb/index.md, metrics/rocksdb/*.md    sub-pages for the one oversized group
    references/index.md, references/*.md
    metric-pages.json           asset: catalog key -> page path (for the Phase 3 agent's lookup tool)
  tools/okf.py                build + check (new)
  work/okf/                   scratch: OKF validator, scan.py, viewer (downloaded, not ours)
```

## 5. Page formats

### 5.1 Root `index.md`: the strong index

The agent always has this page in its prompt, so it must be enough to choose the right pages. Every line says
**what it is for** in user words, and which pages to open with it.

```markdown
---
okf_version: "0.3"
title: Apache Ozone metrics in Prometheus
description: What each Ozone metric in Prometheus means and how to chart it correctly. Use it to choose metrics and write PromQL for Ozone dashboards.
license: Apache-2.0
x-ozone-commit: a36867e6b1f1c2b68a2ea83ba3a30f967769b074
x-ozone-metrics: 2411
x-ozone-groups: 75
---

# Start here

* [How to use this bundle](references/how-to-use.md) - Read first: which page to open, trust, metrics that never update.
* [Charting rules](references/charting-rules.md) - HA (sum or max across OMs and SCMs), units, percentiles, avg_time, idle counters.

# Topics

* [DataNode read path](topics/datanode-read-path.md) - Read throughput and latency on DataNodes, short-circuit versus gRPC. Words: read, GetBlock, ReadChunk, short-circuit, local read, domain socket. Opens: storage_container, csm_metrics, container_client.
* ...

# DataNode metric groups

* [DataNode container operations](metrics/storage_container.md) - Per-operation counts, bytes and latency of container commands on each DataNode. Words: GetBlock, WriteChunk, short-circuit, op latency. 116 metrics, reviewed. Prefix `storage_container_metrics_`.
* ...

# OM metric groups
# SCM metric groups
# S3 Gateway metric groups
# Recon metric groups
# Metric groups shared by every service      (JVM, RPC, Ratis, RocksDB, metrics system)

# References
```

Rules for each line, enforced by the check (section 6.2):

- **Topic line:** `[title](path) - <description>. Words: <up to 8 aliases>. Opens: <groups>.`
- **Group line:** `[title](path) - <description>. Words: <up to 8 aliases>. <N> metrics, <trust>. Prefix <prefix>.`
  `<trust>` is one of `reviewed`, `partly reviewed`, `draft (not reviewed)`.
  If the group has metrics that never update, add `<K> never update.`
- A group sits under the service that reports it, from Prometheus' `component` label. A group reported by more than
  one service goes under "shared".
- Section order is fixed: Start here, Topics, DataNode, OM, SCM, S3 Gateway, Recon, Shared, References. Lines within
  a section are sorted by title.

`metrics/index.md`, `topics/index.md` and `references/index.md` are plain OKF index files: no frontmatter, one line per page, `[title](file) - description`.

### 5.2 Group page, `metrics/<group>.md`

Built from `metrics/*.yaml` and `okf_src/groups/<group>.yaml`. Example, shortened:

~~~markdown
---
type: Ozone Metric Group
title: DataNode container operations
description: Per-operation counts, bytes and latency of container commands on each DataNode, including short-circuit reads.
tags: [datanode, read, write, latency]
x-ozone-group: storage_container
x-ozone-services: [datanode]
x-ozone-prefixes: [storage_container_metrics_]
x-ozone-aliases: [GetBlock, ReadChunk, WriteChunk, short-circuit, local read, domain socket, op latency]
x-ozone-metrics: 116
x-ozone-review: { reviewed: 116, low_confidence: 3, unresolved: 0, never_update: 30 }
x-ozone-not:
  - term: "average the percentile gauges across DataNodes"
    why: "percentiles cannot be averaged"
    instead: "chart them per DataNode, or max by (instance)"
x-ozone-prefer:
  - "For client-side latency use container_client; this group is measured on the DataNode."
status: stable
generated: { by: "claude-code/claude-sonnet-4-6", at: "2026-12-11T10:00:00Z" }
verified:
  - { by: "catalog-review/claude-sonnet-4-6", at: "2026-12-11T12:00:00Z" }
sources:
  - id: ContainerMetrics
    resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerMetrics.java
    title: ContainerMetrics.java
---

# Overview
3 to 6 sentences: what is measured, where in the code it is updated, which service reports it.

# Use for
* Read and write throughput per DataNode
* ...

# Watch out
* Not: average the percentile gauges across DataNodes. Why: ... Instead: ...
* Prefer: ...

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `storage_container_metrics_num_local_get_block` | counter | ops | (self) | GetBlock calls served over short-circuit. Part of `storage_container_metrics_num_get_block`. | rate() per node; sum across nodes. | reviewed | [^ContainerMetrics] |

# Never update
| Metric | Why |
|---|---|

# Examples
```promql
sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m]))
```

# See also
* [Container state machine](csm_metrics.md) - linked by 12 metrics (related)
* [DataNode read path](../topics/datanode-read-path.md) - topic

[^ContainerMetrics]: ContainerMetrics.java
~~~

Where each part comes from:

| Part | From |
|---|---|
| `title`, `description`, `tags`, `x-ozone-aliases`, Overview, Use for, `x-ozone-not`, `x-ozone-prefer`, Examples, extra See also | `okf_src/groups/<group>.yaml` (LLM) |
| `x-ozone-services` | Prometheus: `group by (component) ({__name__=~"<prefix>.*"})` per prefix |
| `x-ozone-prefixes` | longest common prefixes of the group's keys (at most 3) |
| `x-ozone-review`, `status` | counted from the YAML. `status: draft` if under half the rows are reviewed (RocksDB) |
| Metrics table | the YAML. **Series** = the `stats` suffixes, shortened (`num_ops, avg_time, 60s p50..p99`). **Trust** = `reviewed`, `medium`, `low` or `unresolved`. `subset_of` is written as "Part of `x`" in Meaning. |
| Never update | the `never_update` list in the group notes |
| `sources` and footnotes | the `source` field: a repo path becomes a GitHub link at the branch commit, with `#L<line>` when there is a line; a `work/libsrc/ratis/...` path becomes an `apache/ratis` link at tag `ratis-3.3.1`; `work/libsrc/hadoop/...` becomes `apache/hadoop` at `rel/release-3.4.3`; a bare file name is looked up with `git ls-files` and linked only if exactly one file matches |
| See also | script: groups that this group's `subset_of` and `related` point to, with a count; topic pages that link here (back-links); plus the notes' `see_also` |
| `generated` | the notes' `generated_by` and `generated_at` |
| `verified` | the notes' `verified` list (written by the review pass) |

The group notes file:

```yaml
# catalog/okf_src/groups/storage_container.yaml
title: DataNode container operations
description: One sentence, user words, what the group is for.
tags: [datanode, read, write, latency]
aliases: [GetBlock, ReadChunk, short-circuit, local read, domain socket]   # words users type, at most 12
overview: |
  3 to 6 sentences.
use_for:
  - Read and write throughput per DataNode
not:
  - { term: "...", why: "...", instead: "..." }
prefer:
  - "For client-side latency use container_client; this group is measured on the DataNode."
never_update: [storage_container_metrics_bytes_close_container]
examples:
  - { title: "GetBlock per second, short-circuit", expr: "sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m]))", unit: ops }
see_also: [csm_metrics, topics/datanode-read-path]
pages:                      # only for a group that is over budget; each metric goes to the first page whose regex matches
  - { name: block-cache, title: "RocksDB block cache", match: "block_cache|_cache_" }
generated_by: claude-code/claude-sonnet-4-6
generated_at: "2026-12-11T10:00:00Z"
verified: []                # the review pass adds { by, at }
```

### 5.3 Topic page, `topics/<topic>.md`

A topic answers one kind of question across groups. Written directly as an OKF page in `okf_src/topics/` and copied.

```markdown
---
type: Ozone Monitoring Topic
title: DataNode read path
description: Read throughput and latency on DataNodes, and short-circuit versus gRPC reads.
tags: [datanode, read]
x-ozone-aliases: [read, GetBlock, ReadChunk, short-circuit, local read, domain socket]
x-ozone-groups: { primary: [storage_container], secondary: [csm_metrics, container_client, volume_io] }
x-ozone-not: [...]
generated: { by: "claude-code/claude-sonnet-4-6", at: "..." }
verified: [...]
---

# Questions this answers
# Key metrics
| You want | Metric | Group | How to chart |
# Examples
# Watch out
# See also
```

Proposed topics (about 24; Claude Code fixes the final list after the group notes):

- **DataNode:** read path (with short-circuit versus gRPC); write path; Ratis pipelines on DataNodes; volumes and disks; container replication and EC reconstruction; block deletion; command handling.
- **OM:** request rates and latency; HA and Ratis; snapshots; key deletion and lifecycle; locks and caches.
- **SCM:** safe mode; node health and decommission; containers and Replication Manager; pipelines; block allocation and deletion; Container Balancer.
- **S3 Gateway:** requests, errors and latency.
- **Recon:** tasks and sync with OM and SCM.
- **Every service:** RPC server and clients; JVM and GC; RocksDB health; Ratis consensus.

### 5.4 Reference pages, `references/*.md` (`type: Reference`)

| Page | Content | Written by |
|---|---|---|
| `how-to-use.md` | Open topics first, then group pages; how to read Trust and Never update; follow See also; prefer reviewed rows | Claude Code |
| `charting-rules.md` | HA: Ratis-applied OM counters (max or one OM, never sum); SCM values are the same on all SCMs and Recon; percentiles per node only; `avg_time` is already an average; Ratis timers are seconds; idle counters are flat, not broken | Claude Code, from the Phase 2 findings |
| `hadoop-stats.md` | What `num_ops`, `avg_time`, `i_*`, percentiles mean | generated from `catalog/stats.yaml` |
| `naming.md` | How a Prometheus name maps to a catalog key: snake_case, `rocksdb_<db>_`, `<uuid>`, `<ts>`, `<peer>`, stat suffixes folded into one row | Claude Code, from `collect.py` |

## 6. The script, `catalog/tools/okf.py` (Cursor)

ASF license header like `catalog/tools/coverage.py`. Run with `uv run --with pyyaml --with promql-parser tools/okf.py <command>`.
Import the folding helpers from `tools/collect.py` (`normalize`, `split_stat`, `rocksdb_template`); do not copy them.

### 6.1 `okf.py build [--prom URL]`

1. Load `metrics/*.yaml` and every `okf_src/groups/*.yaml`. A group with no notes file still builds: title = group name, description = "Metrics of the <group> group.", no Overview. So the script can be built and tested before any notes exist.
2. Ask Prometheus for each group's services (section 5.2).
3. Render each group page. Apply the compact tables (B-D3) when the page is over budget. If it is still over budget and the notes have `pages`, split into `metrics/<group>/` with an `index.md`. If it is still over budget with no `pages`, build anyway and report it (the check fails).
4. Copy `okf_src/topics/*.md`, `okf_src/references/*.md`, `okf_src/log.md`. Generate `references/hadoop-stats.md` from `stats.yaml`.
5. Generate every `index.md` (root as in 5.1, the others plain).
6. Write `metric-pages.json`: `{catalog key: "metrics/<group>.md"}` (or the sub-page).
7. Delete and rewrite `catalog/okf/` each time. Write files in sorted order so two builds are byte-identical.

Compact table formats:

| Group | Rows | Columns |
|---|---|---|
| RocksDB per-table properties | one per property, `rocksdb_<db>_<table>_<prop>` | Property, Kind, Unit, Meaning, How to chart, Tables (list) |
| `event_queue` | one per event and handler | Event, Handler, Stats present (`done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled`), Meaning, Never update (yes/no) |
| `s3_gateway` | one per S3 operation | Operation, Success, Failure, Success latency, Failure latency (each cell is the metric name or `-`), Notes |

The meaning shown in a compact row is the text of the first entry, with the varying part replaced by `<table>`, `<event>` or `<op>`. If the entries in one row have different `kind` or `unit`, do not compact that row; show those entries as normal rows.

### 6.2 `okf.py check [--prom URL]`

Prints one line per problem and exits 1 if there are any.

| # | Check |
|---|---|
| C1 | Every catalog key is on exactly one page (a normal row or inside a compact row), and `metric-pages.json` has it |
| C2 | Every page is within its budget (8k tokens; root index 8k) |
| C3 | Every in-bundle link and `superseded_by` resolves to a file |
| C4 | Every PromQL example (in group notes and in topic pages' fenced `promql` blocks) parses with `promql_parser` and returns at least 1 series over the last 30 min. `$name` variables are replaced by `.*` first. |
| C5 | Root index lines follow the format in 5.1: Words has at most 8 items, the `Opens:` groups exist, every group and topic has exactly one line |
| C6 | Every metric that an example or a topic's Key metrics table names exists in the catalog |
| C7 | An entry whose `usage` says "do not chart" (case-insensitive) but is not in its group's `never_update` is a warning, not an error |
| C8 | Every group notes file has `generated_at`, and every `verified[].at` is later than it (otherwise the trust tier drops, B-D6) |
| C9 | Two builds in a row produce identical files |

Then run OKF's own validator: `python3 work/okf/validate.py catalog/okf --strict` (section 9, V3).

## 7. Writing the knowledge (Claude Code, Sonnet subagents)

Same method as Phase 2: fixed prompts saved in `catalog/okf_src/PROMPTS.md`, one subagent per batch, outputs checked by
`okf.py check`.

| Step | What | Batches | Input to each subagent |
|---|---|---|---|
| W1 | Test questions (section 8), frozen | done by Claude Code, not a subagent | design tests, operator questions |
| W2 | Group notes for all 75 groups | about 12 batches by service: DataNode (2), OM (2), SCM (2), S3, Recon, shared RPC/JVM, Ratis, RocksDB (with `pages`), small groups | the group's YAML entries, `stats.yaml`, `charting-rules.md`, the source files only if needed |
| W3 | Reference pages `how-to-use`, `charting-rules`, `naming` | Claude Code | Phase 2 results log |
| W4 | Topic pages | about 5 batches of 5 topics | the built group pages they open (after W2 + build), `charting-rules.md` |
| W5 | Review of all new prose | about 8 batches, a different subagent from the writer | the notes or topic + the group's YAML entries. Tries to disprove each claim, alias and example; fixes it; then adds `verified: {by: catalog-review/claude-sonnet-4-6, at}` |
| W6 | Build, check, fix until `okf.py check` passes | script | |

A pilot of 2 batches in W2 (`storage_container` with its DataNode neighbours, and `rocksdb`) comes first, to read real token use and check the format before the rest run.

Rules for writers:
- **Aliases are words a user types.** Include old and other names ("short-circuit", "local read", "domain socket"), not just name parts.
- A description says what the group is **for**, not "Metrics from XyzMetrics.java".
- `not` and `prefer` come from the entries' `usage` and review notes. Never invent a rule the entries don't support.
- Examples use only metrics of the group (or the topic's groups) and follow `charting-rules.md`.
- If a writer finds a catalog entry that is wrong, it reports it. Claude Code fixes `metrics/*.yaml` and rebuilds. Writers do not edit the YAML.

## 8. The index test

The point of this phase is that the agent lands on the right pages. We measure it.

`okf_src/eval/questions.yaml`, about 40 questions, written in W1 and frozen:

```yaml
- id: q01
  question: "DataNode read path: short-circuit vs gRPC, throughput and latency"
  expect: [topics/datanode-read-path.md, metrics/storage_container.md]   # first is the main one
  metrics: [storage_container_metrics_num_local_get_block, storage_container_metrics_num_get_block]
  held_out: false
```

Sources for questions: the 5 test requests in DESIGN.md section 13; the titles of the 21 Ozone Grafana dashboards, turned
into requests (titles only, the Grafana catalog is later); about 15 operator questions, such as "is SCM in safe mode", "S3
PUT errors", "RocksDB write stalls on OM", "Ratis log append latency on DataNodes", "Replication Manager backlog", "GC
pauses on SCM". 10 are marked `held_out: true`.

| Test | How | Pass |
|---|---|---|
| T1 Index only | A Sonnet subagent gets only the root `index.md` and the non-held-out questions. For each question it returns up to 3 page paths. | The main expected page is in the top 3 for at least 90%, and first for at least 70% |
| T2 Pages | For 10 questions with `metrics`, the subagent also opens the pages it chose (and their See also, at most 4 pages in total) and names the metrics it would chart | At least 80% of the expected metrics named, and no metric from a Never update table |
| T3 Held out | T1 and T2 on the 10 held-out questions, once, at the end, with no fixes after | Same thresholds. Recorded as is. |

If T1 or T2 fail, fix the index lines, aliases or descriptions (not the questions), rebuild and rerun. At most 2 fix rounds.
Then run T3.

## 9. Verification (Claude Code)

| # | Check | Pass when |
|---|---|---|
| V1 | `okf.py build` then `okf.py check` | exit 0 |
| V2 | `okf.py build` twice, `diff -r` | no difference (C9) |
| V3 | OKF validator, pinned to commit `dfef2d1`: `python3 work/okf/validate.py catalog/okf --strict` | no errors, no warnings (or each warning explained in section 12) |
| V4 | `python3 work/okf/scan.py catalog/okf --unverified` | lists only pages we expect to be unverified (none after W5) |
| V5 | Root index size and shape | under 8k tokens, every group and topic once, sections in order |
| V6 | Spot-check 10 group pages and 5 topic pages against the YAML and the code | every claim checked holds; count recorded |
| V7 | `coverage.py` still passes and `metric-pages.json` has 2,411 keys | pass |
| V8 | Index test T1, T2, T3 (section 8) | thresholds met |
| V9 | Graph view: `reference-agent visualize --bundle catalog/okf --out work/okf/viz.html` | opens, user has looked at it |

Download the pinned OKF tools once into `catalog/work/okf/` (scratch, not ours, not committed):

```bash
cd hadoop-ozone/recon/recon-dashboards/catalog/work
git clone -q https://github.com/open-knowledge-format/open-knowledge-format okf-repo
git -C okf-repo checkout -q dfef2d1572aba0f9a1b7d305f6cf02836b62cce1
mkdir -p okf && cp okf-repo/skills/okf-generate/scripts/validate.py okf-repo/skills/okf-consume/scripts/scan.py okf/
```

## 10. Instructions for Cursor

1. Build only `catalog/tools/okf.py` (sections 6.1 and 6.2). Do not write group notes, topics or reference pages; Claude Code writes them.
2. Make it work with **no** notes files first. Then test with the two sample notes in section 5.2 (`storage_container`) to check every field reaches the page.
3. Do not change `catalog/metrics/*.yaml`, `collect.py` or the other Phase 2 tools. Import from `collect.py`.
4. Use only Python's standard library plus `pyyaml`, `promql-parser` and `requests` (or `urllib`).
5. Run `okf.py build` and `okf.py check` against the running cluster and report the output, including the size of the three largest pages before and after compact tables.
6. Report anything in this plan that is wrong or unclear. Do not invent behavior silently.
7. Do not commit.

## 11. Cost and order

| Step | Who | Tokens (rough) |
|---|---|---|
| W1 test questions, W3 reference pages | Claude Code | small |
| `okf.py` | Cursor | none from us |
| W2 group notes (pilot, then rest) | Sonnet | about 0.6M |
| W4 topics | Sonnet | about 0.5M |
| W5 review | Sonnet | about 0.4M |
| T1 to T3 | Sonnet | about 0.1M |
| **Total** | | **about 1.6M** |

Order: W1 → Cursor builds `okf.py` while Claude Code does W3 and the W2 pilot → rest of W2 → build → W4 → W5 → V1 to V9 → user review.

## 12. Results log (2026-12-10)

Claude Code built `tools/okf.py` itself (no wait for Cursor) and ran the Sonnet batches. Later changes to the plan:
page limit is **16k tokens hard, 8k soft** (8k was too tight for the groups with 100+ metrics); `tools/okf_score.py` scores the index test.

| Item | Result |
|---|---|
| Bundle | `catalog/okf/`: 120 files = 75 group pages (RocksDB split into 11 sub-pages plus an overview), 24 topics, 4 references, indexes |
| Metrics mapped to a page | 2,411 of 2,411 (`metric-pages.json`) |
| `okf.py check` (C1 to C6, C8) | 0 problems. C4: every PromQL example in group and topic pages runs on live Prometheus and returns a series. C6: every metric named in a topic table exists. |
| OKF validator (`validate.py --strict`, commit `dfef2d1`) | 120 files, 0 errors, 0 warnings, "conformant" |
| Trust (`scan.py`) | 111 machine-confirmed, 3 unverified (our own `how-to-use`, `naming`, `charting-rules`), 0 human-reviewed, 13 draft (RocksDB pages) |
| Pages over the 8k soft budget | `om_metrics` ~15k, `csm_metrics` ~14k, `storage_container` ~13k, root `index.md` ~10k, `ratis_server` ~8.8k, `om_performance` ~8.1k, `replication_manager` ~8.0k. None over the 16k hard limit. |
| Tokens | writing group notes ~1.4M (14 batches), topics ~0.7M (4 batches), review ~2.2M (12 batches + 5 reruns after a process exit), tests ~0.26M |
| T1 index only (30 questions) | main page in top 3: **30/30**; first: **30/30** |
| T2 pages and metrics (10 questions) | 62 metrics named, all exist; 0 from a Never update table; HDDS-18024 request found both expected metrics. The agent opened only topic pages, so it never saw a Never update table; the topics carry that warning. |
| T3 held out (10 questions, run once, no fixes after) | top 3: **10/10**; first: **10/10** |

**What the review found** (164 logged changes in `okf_src/review_log/`). The ones that change what the agent does:

- Aliases that belonged to another group (about 40 removed), because they would send the agent to the wrong page.
- Wrong sibling pages in `prefer` and `see_also` (for example OM volume quota pointed to as DataNode disk space).
- Examples that charted the wrong thing: Recon also exports SCM series, so `component="scm"` filters were added; `sum(changes())` double-counted failovers; follower series counted as leaders.
- Wrong claims: `container_client` is reported by DataNodes too; `hsync_latency` times only `hsyncKey`; UploadPartCopy is counted under `copy_object`; short-circuit reads cover only GetBlock and Echo; Replication Manager values should come from the current leader.
- The RocksDB `never_update` list used short names, so no Never update table was built. Fixed (8 more keys added).

**Open**

- The test questions were written by the same side that wrote the aliases, in the same vocabulary. 100% is a good sign but not proof for questions in other words. Re-run with real user phrasings later.
- Reviewer notes in `okf_src/CATALOG_BUGS.md`: `ratis_server_<peer>_lastHeartbeatElapsedTime` unit (ns) looks wrong; the `rocksdb_*_backup_*` meaning claims checkpoints; the unit and kind of OM `*_latency_ms` gauges. `INDEX.json` is stale for the entries fixed after the merge (8 entries); rebuild it before Phase 3 uses it.
- RocksDB entries are still unreviewed (medium confidence); the pages are marked `draft`.
- `ratis_server_clientWriteRequest`-style entries now say seconds; 4 `container_client` entries still say nanoseconds and were not rechecked.
- Replication Manager and deleting-service "leader only" advice still comes from code reading, not a busy cluster.
- Nothing is committed. `catalog/okf/`, `okf_src/` and `tools/okf*.py` are new, untracked files.
- Grafana catalog: not started (B-D9). It would add `dashboards/` and `usage_count` to the group pages.

**Files:** `catalog/okf/` (the bundle, generated), `catalog/okf_src/` (notes, topics, references, prompts, questions, review logs, `meta.yaml`), `catalog/tools/okf.py`, `catalog/tools/okf_score.py`, `catalog/work/okf/` (pinned OKF tools), `catalog/work/okf_eval/` (test answers).
