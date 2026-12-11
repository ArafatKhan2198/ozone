---
type: Ozone Metric Group
title: RocksDB compaction and write stalls
description: Compaction bytes, time, dropped keys, pending compaction bytes, and write stall time.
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
- rocksdb_<db>_compact_
- rocksdb_<db>_compaction_
- rocksdb_<db>_fifo_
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
x-ozone-metrics: 37
x-ozone-review:
  reviewed: 0
  low_confidence: 0
  unresolved: 0
  never_update: 6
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

Compaction bytes, time, dropped keys, pending compaction bytes, and write stall time.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_compact_read_bytes` | counter | bytes | - | RocksDB ticker COMPACT_READ_BYTES: Bytes read from SST files during compaction. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_read_bytes_marked` | counter | bytes | - | RocksDB ticker COMPACT_READ_BYTES_MARKED: Bytes read during compactions of files marked for compaction. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_read_bytes_periodic` | counter | bytes | - | RocksDB ticker COMPACT_READ_BYTES_PERIODIC: Bytes read during periodic compactions. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_read_bytes_ttl` | counter | bytes | - | RocksDB ticker COMPACT_READ_BYTES_TTL: Bytes read during TTL-triggered compactions. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_write_bytes` | counter | bytes | - | RocksDB ticker COMPACT_WRITE_BYTES: Bytes written to SST files by compaction. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_write_bytes_marked` | counter | bytes | - | RocksDB ticker COMPACT_WRITE_BYTES_MARKED: Bytes written by compactions of files marked for compaction. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_write_bytes_periodic` | counter | bytes | - | RocksDB ticker COMPACT_WRITE_BYTES_PERIODIC: Bytes written by periodic compactions. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compact_write_bytes_ttl` | counter | bytes | - | RocksDB ticker COMPACT_WRITE_BYTES_TTL: Bytes written by TTL-triggered compactions. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_cancelled` | counter | count | - | RocksDB ticker COMPACTION_CANCELLED: Compactions that were cancelled before finishing. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_cpu_time` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB COMPACTION_CPU_TIME from the DB Statistics object: CPU time per compaction job. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_compaction_cpu_total_time` | counter | us | - | RocksDB ticker COMPACTION_CPU_TOTAL_TIME: Total CPU time spent in compaction, in microseconds. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_key_drop_newer_entry` | counter | count | - | RocksDB ticker COMPACTION_KEY_DROP_NEWER_ENTRY: Keys dropped in compaction because a newer entry for the same key exists. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_key_drop_obsolete` | counter | count | - | RocksDB ticker COMPACTION_KEY_DROP_OBSOLETE: Keys dropped in compaction because they were obsolete (deleted and no longer needed). Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_key_drop_range_del` | counter | count | - | RocksDB ticker COMPACTION_KEY_DROP_RANGE_DEL: Keys dropped in compaction because a range delete covered them. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_key_drop_user` | counter | count | - | RocksDB ticker COMPACTION_KEY_DROP_USER: Keys dropped in compaction by a user compaction filter. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_optimized_del_drop_obsolete` | counter | count | - | RocksDB ticker COMPACTION_OPTIMIZED_DEL_DROP_OBSOLETE: Deletes dropped in compaction by the delete-optimization, as obsolete. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_outfile_sync_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB COMPACTION_OUTFILE_SYNC_MICROS from the DB Statistics object: Time spent syncing compaction output files. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_compaction_prefetch_bytes` | gauge | bytes | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB COMPACTION_PREFETCH_BYTES from the DB Statistics object: Bytes prefetched per compaction input read. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_compaction_range_del_drop_obsolete` | counter | count | - | RocksDB ticker COMPACTION_RANGE_DEL_DROP_OBSOLETE: Range deletes dropped in compaction as obsolete. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compaction_time` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB COMPACTION_TIME from the DB Statistics object: Wall time per compaction job. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_estimate_pending_compaction_bytes` | gauge | bytes | - | Estimated bytes compaction must rewrite to bring all levels under their target size (rocksdb.estimate-pending-compaction-bytes). Sum over all column families of the RocksDB instance <db>. | Plot as is; it is a point-in-time value, so never rate() it even though Prometheus types it as a counter. Use max or avg across nodes, or compare per <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:67-100 |
| `rocksdb_<db>_fifo_change_temperature_compactions` | counter | count | - | Number of FIFO compactions that changed file temperature. Ozone uses level compaction, so this stays 0 in practice. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_fifo_max_size_compactions` | counter | count | - | Number of FIFO compactions triggered by the max table files size limit. Stays 0 unless FIFO compaction is configured. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_fifo_ttl_compactions` | counter | count | - | Number of FIFO compactions triggered by TTL. Stays 0 unless FIFO compaction is configured. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_file_read_compaction_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file read latency for compaction reads. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_file_write_compaction_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file write latency for compaction writes. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_filter_operation_total_time` | counter | ns | - | Cumulative time spent in compaction filter operations since the DB was opened. RocksDB reports this in nanoseconds. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_merge_operation_total_time` | counter | ns | - | RocksDB ticker MERGE_OPERATION_TOTAL_TIME: time spent in the merge operator, in nanoseconds per RocksDB statistics.h. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_num_files_in_single_compaction` | gauge | count | average, max, median, percentile95, percentile99, standarddeviation | RocksDB histogram NUM_FILES_IN_SINGLE_COMPACTION: number of input files in one compaction. Series carry the suffixes average, median, percentile95, percentile99, standarddeviation and max, from the RocksDB histogram read at collection time over the lifetime of the Statistics object. <db> is the RocksDB instance. | Each suffix is a gauge computed by RocksDB on the node. Plot per <db> and node; never average percentiles across nodes and do not use rate(). | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_num_subcompactions_scheduled` | gauge | count | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the number of subcompactions scheduled per compaction (RocksDB histogram NUM_SUBCOMPACTIONS_SCHEDULED). Each series is one statistic (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB histogram at scrape time, cumulative over the Statistics lifetime. <db> is the RocksDB instance. | Plot as is, per node and per <db>. Never rate() it. Do not average percentiles or medians across nodes; use max across nodes for a worst-case view. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_read_block_compaction_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the time compactions spend reading one block, in microseconds (RocksDB histogram READ_BLOCK_COMPACTION_MICROS). Each series is one statistic (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB histogram at scrape time, cumulative over the Statistics lifetime. <db> is the RocksDB instance. | Plot as is, per node and per <db>. Never rate() it. Do not average percentiles or medians across nodes; use max across nodes for a worst-case view. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_remote_compact_read_bytes` | counter | bytes | - | Bytes read by remote compaction (RocksDB ticker REMOTE_COMPACT_READ_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_remote_compact_resumed_bytes` | counter | bytes | - | Bytes resumed from a previous attempt by remote compaction (RocksDB ticker REMOTE_COMPACT_RESUMED_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_remote_compact_write_bytes` | counter | bytes | - | Bytes written by remote compaction (RocksDB ticker REMOTE_COMPACT_WRITE_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_stall_micros` | counter | us | - | Total microseconds that writers spent stalled or slowed because of flush or compaction backlog. RocksDB ticker STALL_MICROS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_subcompaction_setup_time` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the time to set up a compaction subcompaction, in microseconds. RocksDB histogram SUBCOMPACTION_SETUP_TIME for the <db> RocksDB (<db> is the database name). Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) as suffixes. | Plot each suffix as is, per node. These are snapshots of a RocksDB statistics histogram, not Hadoop quantiles: never rate() them and never average percentiles across nodes; max is the safe cross-node combination. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_write_stall` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | RocksDB histogram WRITE_STALL: duration of write stalls, in microseconds. Series are the histogram attributes (average, median, percentile95, percentile99, standarddeviation, max) of the RocksDB statistics histogram, read at each snapshot. | Gauge per node; plot as is. Never rate() it and never average percentiles or medians across nodes; use max across nodes if needed. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `rocksdb_<db>_fifo_change_temperature_compactions` | Number of FIFO compactions that changed file temperature. Ozone uses level compaction, so this stays 0 in practice. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. |
| `rocksdb_<db>_fifo_max_size_compactions` | Number of FIFO compactions triggered by the max table files size limit. Stays 0 unless FIFO compaction is configured. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. |
| `rocksdb_<db>_fifo_ttl_compactions` | Number of FIFO compactions triggered by TTL. Stays 0 unless FIFO compaction is configured. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. |
| `rocksdb_<db>_remote_compact_read_bytes` | Bytes read by remote compaction (RocksDB ticker REMOTE_COMPACT_READ_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_remote_compact_resumed_bytes` | Bytes resumed from a previous attempt by remote compaction (RocksDB ticker REMOTE_COMPACT_RESUMED_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_remote_compact_write_bytes` | Bytes written by remote compaction (RocksDB ticker REMOTE_COMPACT_WRITE_BYTES). Stays 0 because Ozone does not use remote compaction. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
