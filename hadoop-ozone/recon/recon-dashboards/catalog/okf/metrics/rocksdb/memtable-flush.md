---
type: Ozone Metric Group
title: RocksDB memtable and flush
description: Memtable sizes, immutable memtable count and flush time and bytes for the whole DB.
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
- rocksdb_<db>_cur_
- rocksdb_<db>_file_
- rocksdb_<db>_flush_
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
x-ozone-metrics: 10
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

Memtable sizes, immutable memtable count and flush time and bytes for the whole DB.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_cur_size_active_mem_table` | gauge | bytes | - | RocksDB property summed over all column families: Approximate size in bytes of the active memtable. <db> is the Ozone RocksDB instance. | This is a point-in-time value that Prometheus reports as a counter type because Ozone registers it with addCounter. Plot as is; do not rate() it. Use max or sum by db across nodes as fits. | unreviewed (medium) | RocksDBStoreMetrics.java:204 |
| `rocksdb_<db>_cur_size_all_mem_tables` | gauge | bytes | - | RocksDB property summed over all column families: Approximate size in bytes of the active memtable and unflushed immutable memtables. <db> is the Ozone RocksDB instance. | This is a point-in-time value that Prometheus reports as a counter type because Ozone registers it with addCounter. Plot as is; do not rate() it. Use max or sum by db across nodes as fits. | unreviewed (medium) | RocksDBStoreMetrics.java:204 |
| `rocksdb_<db>_file_read_flush_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file read latency for flush reads. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_file_write_flush_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file write latency for flush writes. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_flush_time` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of memtable flush durations. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_flush_write_bytes` | counter | bytes | - | Cumulative bytes written by memtable flushes. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_memtable_garbage_bytes_at_flush` | counter | bytes | - | RocksDB ticker MEMTABLE_GARBAGE_BYTES_AT_FLUSH: bytes of overwritten or deleted entries found in memtables when they were flushed. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_memtable_payload_bytes_at_flush` | counter | bytes | - | RocksDB ticker MEMTABLE_PAYLOAD_BYTES_AT_FLUSH: bytes of live entries in memtables when they were flushed. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_num_immutable_mem_table` | gauge | count | - | RocksDB property rocksdb.num-immutable-mem-table: number of immutable memtables not yet flushed, summed over all column families of the RocksDB instance <db>. Read from RocksDB when metrics are collected. | Registered through RocksDBStoreMetrics with addCounter, so Prometheus types it as counter; it is a point-in-time value that can go down. Plot as is per <db> and node. Do not use rate(). | unreviewed (medium) | RocksDBStoreMetrics.java:67-99 |
| `rocksdb_<db>_size_all_mem_tables` | gauge | bytes | - | Approximate memtable size summed over all tables of the <db> RocksDB (<db> is the database name): active, unflushed immutable and pinned immutable memtables. Exposed as a counter type but it is a point-in-time value. | Plot as is per node. Do not rate(). Per-table values sum to this. | unreviewed (medium) | RocksDBStoreMetrics.java:89 |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
