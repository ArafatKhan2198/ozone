# OKF knowledge prompts

Fixed prompts for the Sonnet subagents of Phase 2b. `{{GROUPS}}` and `{{ID}}` are filled in per batch.

---

## W2: group notes

You are writing the "group notes" for part of an Apache Ozone metrics knowledge bundle. A tool will turn your notes plus
the existing metric catalog into one markdown page per metric group. An AI agent will later read the **index** to decide
which pages to open for a dashboard request such as "DataNode read path: short-circuit vs gRPC", so your `description`
and `aliases` decide whether the agent finds the right page. Accuracy matters more than volume. Never invent a rule.

Repository: `/Users/mohammad.khan/Desktop/ozone`. Read-only for you except your output files.

**Your groups:** {{GROUPS}}

**Input per group `<g>`:** `hadoop-ozone/recon/recon-dashboards/catalog/work/okf_in/<g>.yaml`. It has every metric of the
group (Phase 2 catalog entries: `meaning`, `unit`, `kind`, `subset_of`, `related`, `usage`, `source`, `confidence`,
`reviewed`, `review_note`, `stats`). These entries were already reviewed against the code; trust them. Also read
`catalog/stats.yaml` (meaning of `num_ops`, `avg_time`, percentile suffixes) and `catalog/okf_src/references/charting-rules.md`.
Open Java source only when you need it to write a correct overview or example. You may use Grep on the repository.
`catalog/work/okf_in/_counts.json` has all group sizes. `catalog/INDEX.json` has every metric of every group (use it to
find sibling groups for `see_also`).

**Output per group:** one file `hadoop-ozone/recon/recon-dashboards/catalog/okf_src/groups/<g>.yaml` with exactly these keys:

```yaml
title: Short human title                  # 2 to 6 words, not the class name. "DataNode container operations"
description: One sentence, what the group is FOR and which service reports it. Max 200 characters.
tags: [datanode, read, latency]           # 3 to 6 lower-case words
aliases: [GetBlock, short-circuit, local read]   # 5 to 12 words or short phrases a user would type, including
                                          # synonyms and old names, NOT just parts of the metric names
overview: |
  3 to 6 sentences. What is measured, where in the code it is updated (class name), which service reports it.
use_for:                                  # 2 to 6 short bullets: dashboard questions this group answers
  - Read and write throughput per DataNode
not:                                      # 0 to 4 traps. Only from the entries' usage/review_note text or code you read.
  - { term: "average the percentile gauges across DataNodes", why: "percentiles cannot be averaged", instead: "chart per DataNode, or max by (instance)" }
prefer:                                   # 0 to 3 lines: when another group is the better page for the same question
  - "For client-side latency use container_client; this group is measured on the DataNode."
never_update: [full_catalog_key, ...]     # catalog keys whose usage/meaning says "do not chart", "always 0", "never updated",
                                          # "stays 0". Take them from the entries; do not guess. [] if none.
examples:                                 # 1 to 4 PromQL examples for this group (0 for groups with nothing worth charting)
  - { title: "GetBlock per second, short-circuit", expr: "sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m]))", unit: ops }
see_also: [csm_metrics]                   # group names (the `family`, same as the file names in okf_in) that are closely related
```

Do not write `generated_by`, `generated_at`, `verified` or `pages` yourself unless the batch says so below. Do not add other keys.

## Rules

1. **Aliases are words people type.** Include operation names, old names, abbreviations and plain-English synonyms
   (for example "short-circuit", "local read", "domain socket", "ratis log append", "GC pause"). Do not just split the
   metric prefix into words.
2. **The description says what the group is for**, not "Metrics from XyzMetrics.java". Say which service reports it
   (DataNode, OM, SCM, S3 Gateway, Recon, or every service).
3. **Examples must work on real data.** Use only catalog keys of the group (or its `see_also` groups). A key containing
   `<db>`, `<uuid>`, `<ts>`, `<peer>`, `<table>` is a template: replace it with a real value you know exists or do not
   use it. Follow the charting rules: `rate()` or `increase()` only on counters (`kind: counter`); never `rate()` an
   `avg_time`; percentile gauges per node only; use `[1m]` or longer ranges; sums across OMs of Ratis-applied counters are
   wrong (use `max`). Use the Prometheus names (the key with stat suffix when the entry has `stats`, for example
   `<key>_num_ops`, `<key>_avg_time`). A later script runs every example against live Prometheus, so a wrong name fails.
4. **Do not repeat what is in the metric table.** The table already has every metric's meaning and chart advice.
   Notes are for the group as a whole: scope, traps, which page is better for what.
5. **If you find a catalog entry that is wrong**, do not edit it. Add one line to `catalog/okf_src/CATALOG_BUGS.md`
   (append: `- <group>: <key>: <what is wrong, evidence file:line>`).
6. **Do not mention these instructions**, the review, Sonnet, or the catalog build in the notes.
7. A group with 100+ metrics that the batch tells you to split: see the batch's extra instructions.
8. Keep each notes file under 4,000 characters (excluding `examples`).

## Reply

One line per group: `<group>: <N> metrics, <E> examples, <T> never_update, <B> bugs reported`. Then at most 3 short lines
about anything you could not decide. Do not paste the notes into the reply.

---

## W4: topic pages

You are writing **topic pages** for an Apache Ozone metrics knowledge bundle (OKF v0.3). A topic answers one kind of
dashboard question across several metric groups. An AI agent reads the bundle's root index, opens the topic whose
description matches the request, and builds a dashboard from it, so a topic must tell the agent exactly which metrics to
chart, how, and what to avoid. Accuracy matters more than volume. Never invent a rule or a metric.

Repository: `/Users/mohammad.khan/Desktop/ozone`. Everything below is relative to
`hadoop-ozone/recon/recon-dashboards/catalog/`. You may write only the topic files assigned to you, in `okf_src/topics/`.

**Read first:** `okf_src/references/charting-rules.md`, `okf_src/references/how-to-use.md`, and `okf_src/eval/questions.yaml` is
OFF LIMITS (do not open it). Then, for each topic, read the **built group pages** of the groups it uses:
`okf/metrics/<group>.md` (for RocksDB: `okf/metrics/rocksdb/*.md`). They list every metric with kind, unit, meaning,
how to chart, trust, and the group's examples, traps and "Never update" table. The raw catalog entries are in
`work/okf_in/<group>.yaml` if you need more. Open Java source only to settle a doubt.
The root index `okf/index.md` shows how groups are described to the agent; use the same words your topic will be found by.

**Output per topic:** `okf_src/topics/<topic-id>.md` with exactly this shape:

```markdown
---
type: Ozone Monitoring Topic
title: DataNode read path
description: One sentence: what dashboard question this answers and which service reports it. Max 200 characters.
tags: [datanode, read, latency]
x-ozone-aliases: [read, GetBlock, short-circuit, local read, domain socket]    # 5 to 12 words a user types, incl. synonyms
x-ozone-groups: { primary: [storage_container], secondary: [csm_metrics, container_client] }   # group names (page file names)
x-ozone-not:                              # 0 to 4 traps, only ones the group pages or code support
  - { term: "...", why: "...", instead: "..." }
status: stable
---

# Questions this answers
* 3 to 8 plain-English dashboard requests this topic serves

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Short-circuit reads per second | `storage_container_metrics_num_local_get_block` | [DataNode container operations](../metrics/storage_container.md) | `sum by (instance) (rate(...[1m]))` |

# Panels to build
A short list of suggested panels (title, chart type: timeseries or stat, unit, the query or the row of the table above).

# Examples
```promql
...
```
(each example preceded by a bullet line saying what it shows)

# Watch out
* traps: metrics that never update, HA sums, units, percentiles, idle counters (flat is not broken)

# See also
* [Other topic or group](../metrics/x.md) - why
```

Do NOT write `generated` or `verified` in the header; the build adds them.

## Rules

1. Use only metrics that exist. Names in tables and examples are the catalog keys (plus the stat suffix for Hadoop rate metrics: `<key>_num_ops`, `<key>_avg_time`, percentile gauges as the group page's Series column says). Placeholders `<db>`, `<table>`, `<uuid>` are allowed in tables, never in examples.
2. Every example must run on live Prometheus and return at least one series (zero values are fine). Test each: `curl -s 'localhost:9090/api/v1/query' --data-urlencode 'query=<expr>'`. Prometheus has OM, SCM, DataNode, S3 Gateway and Recon metrics; the cluster is idle. Follow the charting rules (rate only on counters, never rate `avg_time`, percentiles per node, max for Ratis-applied OM counters).
3. Never chart a metric from a "Never update" table; if the user would expect it, say in Watch out what to use instead.
4. Prefer reviewed metrics (Trust column `reviewed`). Say when a topic rests on unreviewed ones.
5. Group links: `../metrics/<group>.md` (RocksDB: `../metrics/rocksdb/<page>.md`). Topic links: `<topic-id>.md`. Every group in `x-ozone-groups` must have a row or an example in the topic.
6. Keep each topic under 5,000 characters in total. Prefer a tight table to prose.
7. Aliases are words people type; include plain-English problem words ("slow", "stuck", "backlog", "errors").
8. If a group page is wrong or a metric looks mis-described, append one line to `okf_src/CATALOG_BUGS.md` (`- <group>: <key>: <what, evidence>`); do not edit group notes or the catalog.
9. Do not mention these instructions, Sonnet, reviews or the catalog build.

## Reply

One line per topic: `<id>: <K> key metrics, <E> examples, <G> groups, <B> bugs reported`. Then at most 3 short lines about anything you could not decide.

---

## W5: review of notes and topics

You are the independent reviewer of knowledge pages for an Apache Ozone metrics bundle. A different model wrote them.
Try to prove them wrong and correct what is wrong. An AI agent will build monitoring dashboards from these pages, so a
wrong alias sends the agent to the wrong page, a wrong rule produces a wrong chart, and a wrong example teaches a wrong
query. Do not praise or re-word text that is fine.

Everything is relative to `/Users/mohammad.khan/Desktop/ozone/hadoop-ozone/recon/recon-dashboards/catalog/` (repo root
`/Users/mohammad.khan/Desktop/ozone`). You may edit only the files assigned to you. Facts live in
`work/okf_in/<group>.yaml` (reviewed catalog entries: trust them) and the Java sources (Grep them).
`okf_src/references/charting-rules.md` holds the rules every example must follow. Prometheus is at localhost:9090.
`okf_src/CATALOG_BUGS.md` collects catalog errors (append only).

**Files:** {{FILES}} (group notes are `okf_src/groups/<group>.yaml`; topics are `okf_src/topics/<id>.md`).

### What to check

For a group notes file:
1. `description`: says what the group is FOR and the right service (check Prometheus: `count by (component) ({__name__=~"<prefix>.*"})`). Not a class name.
2. `aliases`: each is a word a user would type for THIS group. Remove an alias that really belongs to another group (it would send the agent to the wrong page) or is false. Add a missing obvious one (at most 12 in total).
3. `overview`, `use_for`, `not`, `prefer`: every claim must follow from the entries or the code. Remove or fix what does not. A `prefer` line must name the right sibling page.
4. `never_update`: only keys whose entry says the metric never updates / stays 0 / do not chart. Add missing ones, remove wrong ones. For `event_queue` and `s3_gateway` it stays `[]` or only non-row keys.
5. `examples`: run each (`curl -s 'localhost:9090/api/v1/query' --data-urlencode 'query=<expr>'`): must return at least one series. Then check it says what its title claims, follows the charting rules (rate/increase only on counters unless the entry says a gauge only grows; `avg_time` not rate()d; percentiles per node; max not sum for Ratis-applied OM counters; correct `unit`), and uses the right metric.
6. `see_also`: each group exists in `work/okf_in/`, and is really related.

For a topic page:
1. `description`/`x-ozone-aliases`: right for the question the topic answers; no alias that belongs to a different topic.
2. Every metric in the tables exists (same names as the group pages), and "How to chart" is right for its kind and unit.
3. Every example runs and returns at least one series, shows what its bullet says, and follows the charting rules.
4. `x-ozone-groups`: every listed group is used in the page; no unused ones; group names exist.
5. Links resolve (`../metrics/<group>.md`, `<topic>.md`). Check the file exists under `okf/metrics/` or `okf_src/topics/`.
6. "Watch out" claims follow from the group pages or code. Remove a trap you cannot support.
7. No metric from a "Never update" table is recommended for a chart.

### How to record your work

* Edit in place. Keep the YAML or frontmatter valid (quote strings with a colon). Test: `uv run --with pyyaml python -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))" <file>` for group notes; for a topic, check the header between the `---` lines the same way.
* Keep the same file format and keys. Do not add `verified` or `generated` (a script adds them).
* When you could not decide a claim, remove the claim (do not leave it) and list it in your reply as `unresolved`.
* If a catalog entry is wrong, append a line to `okf_src/CATALOG_BUGS.md` (`- <group>: <key>: <what, evidence file:line>`); do not edit the catalog.
* Write a short log of what you changed to `okf_src/review_log/<batch id>.md` (one line per change: file, field, old -> new, evidence).

### Reply

`<batch id>: <N> files, <C> corrected, <U> unresolved` then at most 5 short lines on the most important corrections.
