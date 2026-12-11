---
type: Ozone Metric Group
title: RocksDB SST files and levels
description: Live SST size, files and bytes per level, estimated keys, table reader memory, tiered (hot, warm, cold) file reads, trash-queue file deletion and backup bytes read and written.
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
- rocksdb_<db>_backup_
- rocksdb_<db>_cold_
- rocksdb_<db>_files_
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
x-ozone-metrics: 21
x-ozone-review:
  reviewed: 0
  low_confidence: 0
  unresolved: 0
  never_update: 0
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

Live SST size, files and bytes per level, estimated keys, table reader memory, tiered (hot, warm, cold) file reads, trash-queue file deletion and backup bytes read and written.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_backup_read_bytes` | counter | bytes | - | RocksDB ticker BACKUP_READ_BYTES: Bytes read from the DB during backup/checkpoint operations. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_backup_write_bytes` | counter | bytes | - | RocksDB ticker BACKUP_WRITE_BYTES: Bytes written to the backup/checkpoint target. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_cold_file_read_bytes` | counter | bytes | - | RocksDB ticker COLD_FILE_READ_BYTES: Bytes read from files on the cold temperature tier. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_cold_file_read_count` | counter | count | - | RocksDB ticker COLD_FILE_READ_COUNT: Reads from files on the cold temperature tier. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_cool_file_read_bytes` | counter | bytes | - | RocksDB ticker COOL_FILE_READ_BYTES: Bytes read from files on the cool temperature tier. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_cool_file_read_count` | counter | count | - | RocksDB ticker COOL_FILE_READ_COUNT: Reads from files on the cool temperature tier. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_estimate_num_keys` | gauge | count | - | Estimated number of keys in memtables and SST files (rocksdb.estimate-num-keys). RocksDB documents it as possibly very inaccurate. Sum over all column families of the RocksDB instance <db>. | Plot as is; it is a point-in-time value, so never rate() it even though Prometheus types it as a counter. Use max or avg across nodes, or compare per <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:67-100 |
| `rocksdb_<db>_estimate_table_readers_mem` | gauge | bytes | - | Estimated memory used by SST table readers (filter and index blocks), excluding the block cache (rocksdb.estimate-table-readers-mem). Sum over all column families of the RocksDB instance <db>. | Plot as is; it is a point-in-time value, so never rate() it even though Prometheus types it as a counter. Use max or avg across nodes, or compare per <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:67-100 |
| `rocksdb_<db>_files_deleted_from_trash_queue` | counter | count | - | Number of files the SST file manager deleted from its rate-limited trash queue. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_files_deleted_immediately` | counter | count | - | Number of files deleted at once instead of going through the trash queue. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_files_marked_trash` | counter | count | - | Number of files moved to the SST file manager trash queue for delayed, rate-limited deletion. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_hot_file_read_bytes` | counter | bytes | - | RocksDB ticker HOT_FILE_READ_BYTES: bytes read from SST files with the hot temperature. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_hot_file_read_count` | counter | count | - | RocksDB ticker HOT_FILE_READ_COUNT: number of reads from SST files with the hot temperature. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_ice_file_read_bytes` | counter | bytes | - | RocksDB ticker ICE_FILE_READ_BYTES: bytes read from SST files with the ice (cold) temperature. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_ice_file_read_count` | counter | count | - | RocksDB ticker ICE_FILE_READ_COUNT: number of reads from SST files with the ice (cold) temperature. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_live_sst_files_size` | gauge | bytes | - | RocksDB property rocksdb.live-sst-files-size: total size of the SST files of the latest LSM tree version, summed over all column families of the RocksDB instance <db>. Read from RocksDB when metrics are collected. | Registered through RocksDBStoreMetrics with addCounter, so Prometheus types it as counter; it is a point-in-time value that can go down. Plot as is per <db> and node. Do not use rate(). | unreviewed (medium) | RocksDBStoreMetrics.java:67-99 |
| `rocksdb_<db>_num_files_at_level0` | gauge | count | - | Number of live SST files at level 0 of RocksDB instance <db>, summed over column families. Computed from the live file metadata when metrics are collected. | Registered through RocksDBStoreMetrics with addCounter, so Prometheus types it as counter; it is a point-in-time value that can go down. Plot as is; a rising value means compaction is behind. Do not use rate(). | unreviewed (high) | RocksDBStoreMetrics.java:245-295 |
| `rocksdb_<db>_num_sst_read_per_level` | gauge | count | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the number of SST files read per LSM level for one lookup (RocksDB histogram NUM_SST_READ_PER_LEVEL). Each series is one statistic (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB histogram at scrape time, cumulative over the Statistics lifetime. <db> is the RocksDB instance. | Plot as is, per node and per <db>. Never rate() it. Do not average percentiles or medians across nodes; use max across nodes for a worst-case view. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_size_at_level0` | gauge | bytes | - | Total size in bytes of the live SST files at level 0, summed over all tables of the <db> RocksDB (<db> is the database name). Computed from live-file metadata at each snapshot. | Plot as is. Exposed as a counter type but the value can fall, so never rate(); use max across nodes. | unreviewed (medium) | RocksDBStoreMetrics.java:239 |
| `rocksdb_<db>_warm_file_read_bytes` | counter | bytes | - | RocksDB ticker WARM_FILE_READ_BYTES: bytes read from files on the warm temperature tier. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |
| `rocksdb_<db>_warm_file_read_count` | counter | count | - | RocksDB ticker WARM_FILE_READ_COUNT: number of reads from files on the warm temperature tier. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
