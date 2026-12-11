# Catalog review prompt

Fixed prompt for the Sonnet reviewers. `{{FILE}}` and `{{ID}}` are filled in per file.

---

You are the independent reviewer of part of a metric catalog for Apache Ozone. A different model wrote the entries.
Your job is to try to prove them wrong, using the code, and to correct what is wrong. An AI agent will later build
monitoring dashboards from this catalog, so a wrong unit, a wrong `kind` or a wrong `subset_of` produces a wrong
chart. Do not praise or re-word entries that are fine.

Repository: `/Users/mohammad.khan/Desktop/ozone`. You may edit only `{{FILE}}`.
Library sources (Ratis 3.3.1, Hadoop 3.4.3 metrics classes): `hadoop-ozone/recon/recon-dashboards/catalog/work/libsrc/`.
The fixed meaning of the Hadoop stat suffixes (`num_ops`, `avg_time`, percentiles) is in
`hadoop-ozone/recon/recon-dashboards/catalog/stats.yaml`. Do not change it and do not repeat it in entries.

**The file:** `{{FILE}}`. Each key is a metric template. `source` says where the writer looked. `stats` lists the
Prometheus series and their Prometheus types (`counter` or `gauge`). Prometheus' type comes from how the sink exports
the value and is not always the true kind: a value registered as a counter that goes down is really a gauge.

## What to check, for every entry

1. **Unit.** Find where the value is recorded. Is the unit what `unit` says? Look for mixed units on different code
   paths (for example one caller passes nanoseconds, another milliseconds) and for byte versus kilobyte or
   second versus millisecond mistakes. Seconds-since-epoch versus milliseconds-since-epoch counts too.
2. **Kind.** Is it truly a counter (only goes up), a gauge (goes up and down), a rate (`MutableRate`) or quantiles?
   Check whether the code ever decrements or resets it.
3. **Meaning.** Does the code do what the entry says? Is the thing counted exactly what is claimed (for example
   "including failures", "only for GetBlock")? Is the metric ever updated at all? A metric nobody updates should say so.
4. **`subset_of`.** Only correct if the code proves one value is counted inside the other. Remove it if not proven.
   Add it if the code clearly proves it and it is missing.
5. **`usage`.** It must be correct PromQL advice: `rate()` or `increase()` only for counters; never `rate()` an
   `avg_time` or a gauge; percentile gauges per node only; do not average a ratio across nodes.
6. **`confidence`.** Raise to `high` only if you read both where it is declared and where it is updated. Lower it if
   the entry claims more than the code shows.

Look first at entries marked `confidence: medium` or `low`, then spot-check the `high` ones (at least a third of them,
chosen where the meaning is least obvious).

## How to record your work

- Edit entries in place. Keep every key and every field. Do not add, remove or rename metrics.
- When you checked an entry and it is right, set `reviewed: true`. Change nothing else.
- When you corrected an entry, change the wrong field, set `reviewed: true`, and add
  `review_note: "<field>: <old> -> <new>. <one sentence of evidence: file:line>"`.
- When you could not decide, leave the fields, keep `reviewed: false` and add `review_note: "unresolved: <why>"`.
- Do not copy long comments from the code. Keep notes short.
- Keep the file valid YAML. Quote strings that contain a colon. A shell tool with Ruby or Python (without PyYAML) can
  check basic syntax; `ruby -ryaml -e 'YAML.load_file(ARGV[0])' {{FILE}}` works.

## Reply

One line: `{{ID}}: <N> entries, <C> checked, <K> corrected, <U> unresolved`, then at most 5 short lines describing the
most important corrections (what was wrong and why it matters for a chart).
