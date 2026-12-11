---
type: Reference
title: How Prometheus names map to catalog entries
description: How a series name in Prometheus maps to a metric entry on a group page - snake_case names, templates for RocksDB and instance ids, and stat suffixes.
tags: [naming, prometheus]
x-ozone-aliases: [series name, suffix, template, rocksdb db name, uuid, snapshot id, peer]
generated: { by: "claude-code/claude-sonnet-4-6", at: "2026-12-10T00:00:00Z" }
status: stable
---

# Rules

* Ozone's Prometheus sink joins the metrics record name and the metric name and converts CamelCase to snake_case: record `StorageContainerMetrics` plus metric `numGetBlock` becomes `storage_container_metrics_num_get_block`. There is no `# HELP` line in Prometheus, so the meaning comes from these pages.
* Some names are built at run time, for example `numLocal` plus an operation type. The page says so in the Source column.
* A Hadoop rate metric `foo` is one row on the page and several series in Prometheus: `foo_num_ops`, `foo_avg_time`, `foo_i_min_time`, and percentile gauges such as `foo60s99th_percentile_ns`. The **Series** column lists which exist. See [Hadoop metric suffixes](hadoop-stats.md).
* RocksDB: `rocksdb_<db>_<stat>`. `<db>` is the RocksDB instance (for example `om_db`, `scm_db`). Per-table properties are `rocksdb_<db>_<table>_<property>`, with the table name in lowercase.
* Placeholders in keys: `<uuid>` (a DataNode or pipeline id), `<ts>` (a snapshot id), `<peer>` (a Ratis peer id), `<db>`, `<table>`, `<pair>`. Replace them with the real value or match them with a regex such as `rocksdb_.*_estimate_num_keys`.
* The `instance` label is `host:port` of the scraped service. The `component` label is `datanode`, `om`, `scm`, `s3g` or `recon`.
