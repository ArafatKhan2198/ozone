# Catalog batch prompt

Fixed prompt for the Sonnet subagents. `{{BATCH_FILE}}`, `{{OUT_FILE}}` and `{{ID}}` are filled in per batch.
This file is the contract between the batches and `validate.py`. Change both together.

---

You are writing part of a metric catalog for Apache Ozone, so that an AI agent can later build Grafana-style
dashboards from Prometheus metrics. Accuracy matters more than completeness. A wrong meaning is worse than
"unknown".

Repository: `/Users/mohammad.khan/Desktop/ozone` (read-only for you: do not edit anything except your output file).

**Your batch:** read `{{BATCH_FILE}}`. It lists Prometheus metrics (already folded into templates) with the metric
type Prometheus reported for each stat (`stats`). `source_hints` maps each family to guesses at the Java files (or
folders) that define it; the guesses can be wrong. Some batches (`misc-*`) hold several small families.
`library_sources` has the Ratis 3.3.1 and Hadoop 3.4.3 metrics classes, for metrics that Ozone gets from those libraries
(names starting `ratis_`, `rpc_`, `rpcdetailed_`, `jvm_metrics_`, `ugi_metrics_`, `metrics_system_`).
`count` is how many real Prometheus series the template stands for.

**Write:** `{{OUT_FILE}}`, a YAML file with one entry per `base` in the batch, in the same order. Nothing else.

## How to find the truth

1. Open the hinted files. If they don't define the metrics, search for the record name with Grep
   (`@Metrics(`, `MetricsRegistry`, `registry.new`, `Interns.info`, string constants such as `"StorageContainerMetrics"`).
   Ozone turns the record name plus metric name into the Prometheus name by capitalizing both, joining them and
   converting CamelCase to snake_case (`StorageContainerMetrics` + `numGetBlock` becomes
   `storage_container_metrics_num_get_block`).
2. Some names are built at run time, for example `"numLocal" + type` in a loop over an enum. Find the loop, find
   what increments each counter, and read the caller. Say that the name is built at run time in `source`.
3. Ratis and Hadoop metrics are defined in the library sources listed in `library_sources`, not in Ozone code. Search
   there. Ratis metrics are Dropwizard metrics, so the Prometheus name comes from the Dropwizard name with dots turned
   into underscores. If you still cannot find it, write `confidence: low` and say what the name implies.
   RocksDB statistics (`rocksdb_<db>_*`) are RocksDB tickers and histograms; Ozone only exposes them
   (see `RocksDBStoreMetrics.java`). Use your knowledge of the RocksDB statistics, and use `confidence: medium` at most
   unless you read where Ozone reads the value.
4. For `meaning`, find where the value is changed, not only where it is declared. A description string in the code
   can be copy-pasted and wrong. If the description and the update code disagree, trust the update code and say so.

## Stat suffixes (already known; do not re-derive)

Hadoop turns one rate metric `x` into several series. These are fixed. They are in `stats` in the batch file.
Do not write entries per suffix; write one entry for the base.

| Suffix | Type | Meaning |
|---|---|---|
| `num_ops` | counter | Total samples since the process started. Use `rate()` or `increase()`. |
| `avg_time` | gauge | Mean of the samples in the last publish interval that had samples. It keeps its old value while idle. Never `rate()` it. Weight by the `num_ops` rate to combine nodes. |
| `i_num_ops` | gauge | Samples in the last interval that had samples. |
| `i_min_time`, `i_max_time` | gauge | Min and max in that last interval. |
| `min_time`, `max_time` | gauge | Min and max since start. Only when the stat is extended. |
| `stdev_time` | gauge | Standard deviation of the last interval. |
| `<interval>s<NN>th_percentile_<unit>` | gauge | Quantile over a window of `<interval>` seconds, from MutableQuantiles. Per node. Never average across nodes. |

`unit` below is the unit of the sampled value, from the code (for example `Time` samples in `latencyNs` are
nanoseconds). Do not assume milliseconds.

## Entry format

```yaml
<base>:
  meaning: One or two sentences. What is counted or measured, and when it changes.
  unit: ops | bytes | ns | us | ms | s | count | percent | ratio | bool | state | other
  kind: counter | gauge | rate | quantiles | unknown
  subset_of: <other base in this catalog, or null>
  related: [<other bases that are used together with it>]
  usage: How to chart it: which PromQL function, how to combine nodes, what NOT to do.
  source: <path:line>, and "(name built at run time)" when that is true
  confidence: high | medium | low
```

Rules:

- `kind` follows the code and the batch's types: a `Mutable*Counter*` is a counter; `MutableGauge*` or a
  value read at snapshot time is a gauge; `ConcurrentMutableRate`/`MutableRate` is `rate`; `newQuantiles` is
  `quantiles`.
- `unit`: use `unknown`-free values from the list. If you can't tell, use `other` and say why in `meaning`.
- `subset_of` only when the code proves it (one counter is incremented inside the branch of another). Gargi's
  example: `num_local_get_block` is incremented only for short-circuit reads and is a subset of `num_get_block`.
- `usage` must be correct PromQL advice. Counters: `rate()`/`increase()`. Gauges: plot as is, or `avg`/`max`
  across nodes. Percentile gauges: per node only. Never `rate()` an `avg_time`.
- `confidence: high` only if you read both the declaration and the code that updates it. `medium` if you read
  one of them. `low` if you inferred from the name.
- Where a template has `<db>`, `<uuid>`, `<ts>` or `<peer>`, those are instance parts. Say what the part is
  in `meaning`.
- Do not copy long comments from the code. Do not write marketing words. Plain, short sentences.
- If you cannot find the metric anywhere, still write the entry: `meaning` says what the name implies,
  `source: unknown`, `confidence: low`.

## Output check

Before you finish, re-read your file and check: every `base` of the batch has exactly one entry, every field is
present, `kind` and `confidence` use only the allowed words, and the file is valid YAML (quote any string that
contains a colon). Reply with one line: `{{ID}}: <N> entries, <H> high, <M> medium, <L> low`.
