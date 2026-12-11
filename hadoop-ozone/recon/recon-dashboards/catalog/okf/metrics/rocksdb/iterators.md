---
type: Ozone Metric Group
title: RocksDB iterators and seeks
description: Iterators created and deleted, DB seek time, seek, next and prev counts, bytes read through iterators and reseeks.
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
- rocksdb_<db>_db_
- rocksdb_<db>_no_
- rocksdb_<db>_number_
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
x-ozone-metrics: 12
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
---

# Overview

Iterators created and deleted, DB seek time, seek, next and prev counts, bytes read through iterators and reseeks.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_db_seek` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB DB_SEEK from the DB Statistics object: Latency of iterator Seek calls. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_iter_bytes_read` | counter | bytes | - | RocksDB ticker ITER_BYTES_READ: bytes of keys and values returned by iterators. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_no_iterator_created` | counter | count | - | RocksDB ticker NO_ITERATOR_CREATED: number of iterators created. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_no_iterator_deleted` | counter | count | - | RocksDB ticker NO_ITERATOR_DELETED: number of iterators deleted. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_number_db_next` | counter | ops | - | Number of iterator Next() calls (RocksDB ticker NUMBER_DB_NEXT). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_db_next_found` | counter | ops | - | Number of iterator Next() calls that landed on a valid entry. Subset of number_db_next. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). Part of `rocksdb_<db>_number_db_next`. | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_db_prev` | counter | ops | - | Number of iterator Prev() calls (RocksDB ticker NUMBER_DB_PREV). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_db_prev_found` | counter | ops | - | Number of iterator Prev() calls that landed on a valid entry. Subset of number_db_prev. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). Part of `rocksdb_<db>_number_db_prev`. | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_db_seek` | counter | ops | - | Number of iterator Seek calls (RocksDB ticker NUMBER_DB_SEEK). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_db_seek_found` | counter | ops | - | Number of iterator Seek calls that landed on a valid entry. Subset of number_db_seek. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). Part of `rocksdb_<db>_number_db_seek`. | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_iter_skip` | counter | count | - | Number of internal keys (for example tombstones or hidden versions) skipped by iterators (RocksDB ticker NUMBER_ITER_SKIP). A high rate relative to number_db_next suggests many deletes. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_of_reseeks_in_iteration` | counter | count | - | Number of times an iterator re-seeked instead of calling Next() because too many entries were skipped (RocksDB ticker NUMBER_OF_RESEEKS_IN_ITERATION). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
