---
type: Ozone Metric Group
title: RocksDB write path and WAL
description: Keys and bytes written, DB write time, WAL bytes and syncs, write batching, transactions and sync time.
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
- rocksdb_<db>_number_
- rocksdb_<db>_txn_
- rocksdb_<db>_write_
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
x-ozone-metrics: 25
x-ozone-review:
  reviewed: 0
  low_confidence: 6
  unresolved: 0
  never_update: 5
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

Keys and bytes written, DB write time, WAL bytes and syncs, write batching, transactions and sync time.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_bytes_per_write` | gauge | bytes | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB BYTES_PER_WRITE from the DB Statistics object: Bytes written per write operation. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_bytes_written` | counter | bytes | - | RocksDB ticker BYTES_WRITTEN: Uncompressed bytes written to the DB by Put, Delete, Merge and write batches. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_db_write` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB DB_WRITE from the DB Statistics object: Latency of DB write calls (write batch commit). The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_file_write_db_open_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file write latency while opening the DB. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_last_sequence_number` | counter | count | - | Latest RocksDB write sequence number of instance <db>. It grows with every write batch applied. | Registered as a counter and only grows. Use rate() for write throughput per <db>, or compare across OM/SCM nodes to see replication lag. Resets are not expected. | unreviewed (medium) | RocksDBStoreMetrics.java:297-304 |
| `rocksdb_<db>_manifest_file_sync_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | RocksDB histogram MANIFEST_FILE_SYNC_MICROS: time to sync the MANIFEST file. Series carry the suffixes average, median, percentile95, percentile99, standarddeviation and max, from the RocksDB histogram read at collection time over the lifetime of the Statistics object. <db> is the RocksDB instance. | Each suffix is a gauge computed by RocksDB on the node. Plot per <db> and node; never average percentiles across nodes and do not use rate(). | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_number_keys_updated` | counter | count | - | Number of keys updated in place in the memtable (RocksDB ticker NUMBER_KEYS_UPDATED). Normally 0 unless in-place update is enabled. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_keys_written` | counter | count | - | Number of keys written to the database (RocksDB ticker NUMBER_KEYS_WRITTEN). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_rate_limiter_drains` | counter | count | - | Number of times the RocksDB rate limiter was drained, that is, requests had to wait for tokens (RocksDB ticker NUMBER_RATE_LIMITER_DRAINS). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_wbwi_ingest` | counter | count | - | Number of write batches with index (WBWI) ingested directly into the memtable (RocksDB ticker NUMBER_WBWI_INGEST). Ozone does not normally use this. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_sst_batch_size` | gauge | other | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the batch size RocksDB uses when reading or writing SST files (unit not documented here). RocksDB histogram SST_BATCH_SIZE for the <db> RocksDB (<db> is the database name). Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) as suffixes. | Plot each suffix as is, per node. These are snapshots of a RocksDB statistics histogram, not Hadoop quantiles: never rate() them and never average percentiles across nodes; max is the safe cross-node combination. | unreviewed (low) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_sst_write_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the time of individual SST file writes, in microseconds. RocksDB histogram SST_WRITE_MICROS for the <db> RocksDB (<db> is the database name). Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) as suffixes. | Plot each suffix as is, per node. These are snapshots of a RocksDB statistics histogram, not Hadoop quantiles: never rate() them and never average percentiles across nodes; max is the safe cross-node combination. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_table_sync_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of the time to sync an SST file to disk, in microseconds. RocksDB histogram TABLE_SYNC_MICROS for the <db> RocksDB (<db> is the database name). Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) as suffixes. | Plot each suffix as is, per node. These are snapshots of a RocksDB statistics histogram, not Hadoop quantiles: never rate() them and never average percentiles across nodes; max is the safe cross-node combination. | unreviewed (medium) | RocksDBStoreMetrics.java:173 |
| `rocksdb_<db>_txn_duplicate_key_overhead` | counter | count | - | RocksDB write-prepared transaction statistic: overhead from duplicate keys in a batch. Ozone does not use RocksDB transactions, so expect 0. RocksDB ticker TXN_DUPLICATE_KEY_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_txn_get_try_again` | counter | count | - | RocksDB transaction statistic: Get calls that returned TryAgain. Expect 0 in Ozone. RocksDB ticker TXN_GET_TRY_AGAIN for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_txn_old_commit_map_mutex_overhead` | counter | count | - | RocksDB write-prepared transaction statistic: overhead of the old-commit-map mutex. Expect 0 in Ozone. RocksDB ticker TXN_OLD_COMMIT_MAP_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_txn_prepare_mutex_overhead` | counter | count | - | RocksDB write-prepared transaction statistic: overhead of the prepare mutex. Expect 0 in Ozone. RocksDB ticker TXN_PREPARE_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_txn_snapshot_mutex_overhead` | counter | count | - | RocksDB write-prepared transaction statistic: overhead of the snapshot mutex. Expect 0 in Ozone. RocksDB ticker TXN_SNAPSHOT_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_wal_file_bytes` | counter | bytes | - | RocksDB ticker WAL_FILE_BYTES: bytes written to the write-ahead log. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |
| `rocksdb_<db>_wal_file_sync_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | RocksDB histogram WAL_FILE_SYNC_MICROS: time of each WAL file sync, in microseconds. Series are the histogram attributes (average, median, percentile95, percentile99, standarddeviation, max) of the RocksDB statistics histogram, read at each snapshot. | Gauge per node; plot as is. Never rate() it and never average percentiles or medians across nodes; use max across nodes if needed. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_wal_file_synced` | counter | count | - | RocksDB ticker WAL_FILE_SYNCED: number of WAL syncs. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |
| `rocksdb_<db>_write_done_by_other` | counter | count | - | RocksDB ticker WRITE_DONE_BY_OTHER: writes completed by another thread in a write group. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |
| `rocksdb_<db>_write_done_by_self` | counter | count | - | RocksDB ticker WRITE_DONE_BY_SELF: writes completed by the calling thread (group leader). Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |
| `rocksdb_<db>_write_raw_block_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | RocksDB histogram WRITE_RAW_BLOCK_MICROS: time to write a raw block to an SST file, in microseconds. Series are the histogram attributes (average, median, percentile95, percentile99, standarddeviation, max) of the RocksDB statistics histogram, read at each snapshot. | Gauge per node; plot as is. Never rate() it and never average percentiles or medians across nodes; use max across nodes if needed. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_write_with_wal` | counter | count | - | RocksDB ticker WRITE_WITH_WAL: writes that went to the write-ahead log. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `rocksdb_<db>_txn_duplicate_key_overhead` | RocksDB write-prepared transaction statistic: overhead from duplicate keys in a batch. Ozone does not use RocksDB transactions, so expect 0. RocksDB ticker TXN_DUPLICATE_KEY_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_txn_get_try_again` | RocksDB transaction statistic: Get calls that returned TryAgain. Expect 0 in Ozone. RocksDB ticker TXN_GET_TRY_AGAIN for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_txn_old_commit_map_mutex_overhead` | RocksDB write-prepared transaction statistic: overhead of the old-commit-map mutex. Expect 0 in Ozone. RocksDB ticker TXN_OLD_COMMIT_MAP_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_txn_prepare_mutex_overhead` | RocksDB write-prepared transaction statistic: overhead of the prepare mutex. Expect 0 in Ozone. RocksDB ticker TXN_PREPARE_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_txn_snapshot_mutex_overhead` | RocksDB write-prepared transaction statistic: overhead of the snapshot mutex. Expect 0 in Ozone. RocksDB ticker TXN_SNAPSHOT_MUTEX_OVERHEAD for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
