---
type: Ozone Metric Group
title: RocksDB read hits, bloom filters, seek filters
description: Where reads are served (memtable, level 0, 1, 2+), bloom filter effectiveness and last-level versus other-level read and seek stats.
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
- rocksdb_<db>_bloom_
- rocksdb_<db>_last_
- rocksdb_<db>_non_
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
x-ozone-metrics: 27
x-ozone-review:
  reviewed: 0
  low_confidence: 12
  unresolved: 0
  never_update: 2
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

Where reads are served (memtable, level 0, 1, 2+), bloom filter effectiveness and last-level versus other-level read and seek stats.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_bloom_filter_full_positive` | counter | count | - | RocksDB ticker BLOOM_FILTER_FULL_POSITIVE: Full-filter bloom checks that returned positive (key may exist). Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bloom_filter_full_true_positive` | counter | count | - | RocksDB ticker BLOOM_FILTER_FULL_TRUE_POSITIVE: Full-filter bloom positives where the key really existed. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bloom_filter_prefix_checked` | counter | count | - | RocksDB ticker BLOOM_FILTER_PREFIX_CHECKED: Prefix bloom filter checks performed. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bloom_filter_prefix_true_positive` | counter | count | - | RocksDB ticker BLOOM_FILTER_PREFIX_TRUE_POSITIVE: Prefix bloom positives where the prefix really existed. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bloom_filter_prefix_useful` | counter | count | - | RocksDB ticker BLOOM_FILTER_PREFIX_USEFUL: Prefix bloom checks that avoided a file read. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bloom_filter_useful` | counter | count | - | RocksDB ticker BLOOM_FILTER_USEFUL: Bloom filter checks that avoided reading an SST file because the key was absent. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_get_hit_l0` | counter | count | - | Number of point lookups served from a level 0 file. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_get_hit_l1` | counter | count | - | Number of point lookups served from a level 1 file. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_get_hit_l2_and_up` | counter | count | - | Number of point lookups served from level 2 or deeper files. RocksDB ticker, read at each snapshot. <db> is the RocksDB instance name. | Use rate() or increase() per node. Sum across nodes only if the same <db> is meant. The value resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-198 |
| `rocksdb_<db>_last_level_read_bytes` | counter | bytes | - | RocksDB ticker LAST_LEVEL_READ_BYTES: bytes read from SST files in the last LSM level. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_read_count` | counter | count | - | RocksDB ticker LAST_LEVEL_READ_COUNT: number of reads from SST files in the last LSM level. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_seek_data` | counter | count | - | RocksDB ticker for the last LSM level: seeks that had to read data blocks. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_seek_data_useful_filter_match` | counter | count | - | RocksDB ticker for the last LSM level: data-reading seeks where the filter matched and the data was useful. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_seek_data_useful_no_filter` | counter | count | - | RocksDB ticker for the last LSM level: data-reading seeks without a usable filter where the data was useful. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_seek_filter_match` | counter | count | - | RocksDB ticker for the last LSM level: seeks where the filter matched, so data had to be read. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_last_level_seek_filtered` | counter | count | - | RocksDB ticker for the last LSM level: seeks that the filter allowed to skip, so no data was read. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_memtable_hit` | counter | count | - | RocksDB ticker MEMTABLE_HIT: number of lookups answered from a memtable. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_memtable_miss` | counter | count | - | RocksDB ticker MEMTABLE_MISS: number of lookups not answered from a memtable. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_read_bytes` | counter | bytes | - | RocksDB ticker NON_LAST_LEVEL_READ_BYTES: bytes read from SST files in levels other than the last. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_read_count` | counter | count | - | RocksDB ticker NON_LAST_LEVEL_READ_COUNT: number of reads from SST files in levels other than the last. <db> is the RocksDB instance name (for example om, scm, datanode container db). | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; sum across nodes if needed. Resets when the process restarts. | unreviewed (medium) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_seek_data` | counter | count | - | RocksDB ticker for levels other than the last: seeks that had to read data blocks. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_seek_data_useful_filter_match` | counter | count | - | RocksDB ticker for levels other than the last: data-reading seeks where the filter matched and the data was useful. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_seek_data_useful_no_filter` | counter | count | - | RocksDB ticker for levels other than the last: data-reading seeks without a usable filter where the data was useful. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_seek_filter_match` | counter | count | - | RocksDB ticker for levels other than the last: seeks where the filter matched, so data had to be read. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_non_last_level_seek_filtered` | counter | count | - | RocksDB ticker for levels other than the last: seeks that the filter allowed to skip, so no data was read. Meaning inferred from the RocksDB ticker name; <db> is the RocksDB instance. | Monotonic counter from RocksDB statistics. Use rate() or increase() per <db> and node; compare with the sibling seek counters as ratios. Resets on restart. | unreviewed (low) | RocksDBStoreMetrics.java:187-197 |
| `rocksdb_<db>_timestamp_filter_table_checked` | counter | count | - | SST files checked against a timestamp filter on read. Ozone does not use user timestamps, so expect 0. RocksDB ticker TIMESTAMP_FILTER_TABLE_CHECKED for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_timestamp_filter_table_filtered` | counter | count | - | SST files skipped by the timestamp filter. Expect 0 in Ozone. RocksDB ticker TIMESTAMP_FILTER_TABLE_FILTERED for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (low) | RocksDBStoreMetrics.java:195 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `rocksdb_<db>_timestamp_filter_table_checked` | SST files checked against a timestamp filter on read. Ozone does not use user timestamps, so expect 0. RocksDB ticker TIMESTAMP_FILTER_TABLE_CHECKED for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_timestamp_filter_table_filtered` | SST files skipped by the timestamp filter. Expect 0 in Ozone. RocksDB ticker TIMESTAMP_FILTER_TABLE_FILTERED for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
