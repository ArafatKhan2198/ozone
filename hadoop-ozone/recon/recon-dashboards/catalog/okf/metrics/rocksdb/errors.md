---
type: Ozone Metric Group
title: RocksDB errors and corruption
description: Background error handler, async read error, corruption, checksum mismatch, file error and merge failure counters, plus two always-0 sentinels (ticker_enum_max, histogram_enum_max).
tags:
- rocksdb
- om
- scm
- compaction
- cache
- latency
x-ozone-group: rocksdb
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- rocksdb_<db>_error_
- rocksdb_<db>_file_
- rocksdb_<db>_sst_
x-ozone-aliases:
- write stall
- block cache hit ratio
- pending compaction
- compaction backlog
- memtable
- SST files
- WAL sync
- bloom filter
- om.db
- metadata db slow
- RocksDB statistics
- LSM tree
x-ozone-metrics: 17
x-ozone-review:
  reviewed: 0
  low_confidence: 1
  unresolved: 0
  never_update: 3
status: draft
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: RocksDBStoreMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java
  title: RocksDBStoreMetrics.java
- id: RocksDBStoreMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java
  title: RocksDBStoreMetrics.java
---

# Overview

Background error handler, async read error, corruption, checksum mismatch, file error and merge failure counters, plus two always-0 sentinels (ticker_enum_max, histogram_enum_max).

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_async_read_error_count` | counter | count | - | RocksDB ticker ASYNC_READ_ERROR_COUNT: Number of asynchronous file reads that failed. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_checksum_mismatch_count` | counter | count | - | RocksDB ticker BLOCK_CHECKSUM_MISMATCH_COUNT: Block checksum mismatches found on read. Non-zero means possible corruption. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_error_handler_autoresume_count` | counter | count | - | Number of times the RocksDB error handler tried to auto-resume after a background error. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_error_handler_autoresume_retry_count` | gauge | count | average, max, median, percentile95, percentile99, standarddeviation | Distribution of retry counts per error-handler auto-resume. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_error_handler_autoresume_retry_total_count` | counter | count | - | Total retry attempts made by the error handler across all auto-resumes. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_error_handler_autoresume_success_count` | counter | count | - | Number of auto-resumes by the error handler that succeeded. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_error_handler_bg_error_count` | counter | count | - | Number of background errors RocksDB handled in total. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_error_handler_bg_io_error_count` | counter | count | - | Number of background errors that were I/O errors. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_error_handler_bg_retryable_io_error_count` | counter | count | - | Number of background I/O errors that were retryable. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_file_read_corruption_retry_count` | counter | count | - | Number of file reads that hit a checksum corruption and were retried. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_file_read_corruption_retry_success_count` | counter | count | - | Number of corruption retries of file reads that then succeeded. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_histogram_enum_max` | gauge | other | average, max, median, percentile95, percentile99, standarddeviation | Sentinel entry. HistogramType.values() includes a HISTOGRAM_ENUM_MAX marker and Ozone exports it like a real histogram, so the series is always 0 and carries no information. | Do not chart. Ignore it. | unreviewed (medium) | RocksDBStoreMetrics.java:161 |
| `rocksdb_<db>_no_file_errors` | counter | count | - | RocksDB ticker NO_FILE_ERRORS: number of errors opening table files. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_number_merge_failures` | counter | count | - | Number of failed merge operations (RocksDB ticker NUMBER_MERGE_FAILURES). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_sst_footer_corruption_count` | counter | count | - | Number of SST files whose footer was found corrupt when read. RocksDB ticker SST_FOOTER_CORRUPTION_COUNT for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_sst_user_defined_index_load_fail_count` | counter | count | - | Number of failures loading a user-defined index from SST files. Ozone does not use user-defined indexes, so it should stay 0. RocksDB ticker SST_USER_DEFINED_INDEX_LOAD_FAIL_COUNT for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_ticker_enum_max` | counter | count | - | End marker of the RocksDB ticker enum, not a real statistic. Ozone exports it because it loops over all TickerType values; expect a constant 0. RocksDB ticker TICKER_ENUM_MAX for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Ignore; constant 0 sentinel. | unreviewed (low) | RocksDBStoreMetrics.java:195 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `rocksdb_<db>_histogram_enum_max` | Sentinel entry. HistogramType.values() includes a HISTOGRAM_ENUM_MAX marker and Ozone exports it like a real histogram, so the series is always 0 and carries no information. |
| `rocksdb_<db>_sst_user_defined_index_load_fail_count` | Number of failures loading a user-defined index from SST files. Ozone does not use user-defined indexes, so it should stay 0. RocksDB ticker SST_USER_DEFINED_INDEX_LOAD_FAIL_COUNT for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_ticker_enum_max` | End marker of the RocksDB ticker enum, not a real statistic. Ozone exports it because it loops over all TickerType values; expect a constant 0. RocksDB ticker TICKER_ENUM_MAX for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
