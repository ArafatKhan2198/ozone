---
type: Ozone Metric Group
title: RocksDB block cache
description: Block cache hits, misses, usage and capacity, split by data, index and filter blocks, plus row and secondary caches.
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
- rocksdb_<db>_block_
- rocksdb_<db>_compressed_
- rocksdb_<db>_secondary_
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
x-ozone-metrics: 44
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
---

# Overview

Block cache hits, misses, usage and capacity, split by data, index and filter blocks, plus row and secondary caches.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_block_cache_add` | counter | count | - | RocksDB ticker BLOCK_CACHE_ADD: Blocks added to the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_add_failures` | counter | count | - | RocksDB ticker BLOCK_CACHE_ADD_FAILURES: Block cache insertions that failed, for example because the cache was full with strict capacity limit. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_add_redundant` | counter | count | - | RocksDB ticker BLOCK_CACHE_ADD_REDUNDANT: Block cache insertions skipped because the block was already in the cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_bytes_read` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_BYTES_READ: Bytes read from the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_bytes_write` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_BYTES_WRITE: Bytes written into the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_capacity` | gauge | bytes | - | RocksDB property summed over all column families: Block cache capacity in bytes (property block-cache-capacity). <db> is the Ozone RocksDB instance. | This is a point-in-time value that Prometheus reports as a counter type because Ozone registers it with addCounter. Plot as is; do not rate() it. Use max or sum by db across nodes as fits. | unreviewed (medium) | RocksDBStoreMetrics.java:204 |
| `rocksdb_<db>_block_cache_compression_dict_add` | counter | count | - | RocksDB ticker BLOCK_CACHE_COMPRESSION_DICT_ADD: Compression dictionary blocks added to the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_compression_dict_add_redundant` | counter | count | - | RocksDB ticker BLOCK_CACHE_COMPRESSION_DICT_ADD_REDUNDANT: Compression dictionary block insertions skipped because already cached. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_compression_dict_bytes_insert` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_COMPRESSION_DICT_BYTES_INSERT: Bytes of compression dictionary blocks inserted into the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_compression_dict_hit` | counter | count | - | RocksDB ticker BLOCK_CACHE_COMPRESSION_DICT_HIT: Block cache hits for compression dictionary blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_hit`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_compression_dict_miss` | counter | count | - | RocksDB ticker BLOCK_CACHE_COMPRESSION_DICT_MISS: Block cache misses for compression dictionary blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_miss`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_data_add` | counter | count | - | RocksDB ticker BLOCK_CACHE_DATA_ADD: Data blocks added to the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_data_add_redundant` | counter | count | - | RocksDB ticker BLOCK_CACHE_DATA_ADD_REDUNDANT: Data block insertions skipped because already cached. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_data_bytes_insert` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_DATA_BYTES_INSERT: Bytes of data blocks inserted into the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_data_hit` | counter | count | - | RocksDB ticker BLOCK_CACHE_DATA_HIT: Block cache hits for data blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_hit`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_data_miss` | counter | count | - | RocksDB ticker BLOCK_CACHE_DATA_MISS: Block cache misses for data blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_miss`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_filter_add` | counter | count | - | RocksDB ticker BLOCK_CACHE_FILTER_ADD: Filter (bloom) blocks added to the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_filter_add_redundant` | counter | count | - | RocksDB ticker BLOCK_CACHE_FILTER_ADD_REDUNDANT: Filter block insertions skipped because already cached. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_filter_bytes_insert` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_FILTER_BYTES_INSERT: Bytes of filter blocks inserted into the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_filter_hit` | counter | count | - | RocksDB ticker BLOCK_CACHE_FILTER_HIT: Block cache hits for filter blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_hit`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_filter_miss` | counter | count | - | RocksDB ticker BLOCK_CACHE_FILTER_MISS: Block cache misses for filter blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_miss`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_hit` | counter | count | - | RocksDB ticker BLOCK_CACHE_HIT: Total block cache hits, all block types. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_index_add` | counter | count | - | RocksDB ticker BLOCK_CACHE_INDEX_ADD: Index blocks added to the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_index_add_redundant` | counter | count | - | RocksDB ticker BLOCK_CACHE_INDEX_ADD_REDUNDANT: Index block insertions skipped because already cached. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_index_bytes_insert` | counter | bytes | - | RocksDB ticker BLOCK_CACHE_INDEX_BYTES_INSERT: Bytes of index blocks inserted into the block cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_index_hit` | counter | count | - | RocksDB ticker BLOCK_CACHE_INDEX_HIT: Block cache hits for index blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_hit`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_index_miss` | counter | count | - | RocksDB ticker BLOCK_CACHE_INDEX_MISS: Block cache misses for index blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). Part of `rocksdb_<db>_block_cache_miss`. | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_miss` | counter | count | - | RocksDB ticker BLOCK_CACHE_MISS: Total block cache misses, all block types. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. Hit ratio = rate(hit)/(rate(hit)+rate(miss)). | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_block_cache_pinned_usage` | gauge | bytes | - | RocksDB property summed over all column families: Bytes of block cache entries that are pinned (property block-cache-pinned-usage). <db> is the Ozone RocksDB instance. | This is a point-in-time value that Prometheus reports as a counter type because Ozone registers it with addCounter. Plot as is; do not rate() it. Use max or sum by db across nodes as fits. | unreviewed (medium) | RocksDBStoreMetrics.java:204 |
| `rocksdb_<db>_block_cache_usage` | gauge | bytes | - | RocksDB property summed over all column families: Bytes used by entries in the block cache (property block-cache-usage). <db> is the Ozone RocksDB instance. | This is a point-in-time value that Prometheus reports as a counter type because Ozone registers it with addCounter. Plot as is; do not rate() it. Use max or sum by db across nodes as fits. | unreviewed (medium) | RocksDBStoreMetrics.java:204 |
| `rocksdb_<db>_compressed_secondary_cache_dummy_hits` | counter | count | - | RocksDB ticker COMPRESSED_SECONDARY_CACHE_DUMMY_HITS: Dummy-entry hits in the compressed secondary cache (used to size the cache). Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compressed_secondary_cache_hits` | counter | count | - | RocksDB ticker COMPRESSED_SECONDARY_CACHE_HITS: Hits in the compressed secondary cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compressed_secondary_cache_promotion_skips` | counter | count | - | RocksDB ticker COMPRESSED_SECONDARY_CACHE_PROMOTION_SKIPS: Promotions from the compressed secondary cache to the primary cache that were skipped. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compressed_secondary_cache_promotions` | counter | count | - | RocksDB ticker COMPRESSED_SECONDARY_CACHE_PROMOTIONS: Promotions from the compressed secondary cache to the primary cache. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_persistent_cache_hit` | counter | count | - | Number of block lookups served by the RocksDB persistent cache (RocksDB ticker PERSISTENT_CACHE_HIT). Stays 0 when no persistent cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_persistent_cache_miss` | counter | count | - | Number of block lookups that missed the RocksDB persistent cache (RocksDB ticker PERSISTENT_CACHE_MISS). Stays 0 when no persistent cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_row_cache_hit` | counter | count | - | Number of Get calls served from the RocksDB row cache (RocksDB ticker ROW_CACHE_HIT). Stays 0 when no row cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_row_cache_miss` | counter | count | - | Number of Get calls that missed the row cache (RocksDB ticker ROW_CACHE_MISS). Stays 0 when no row cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_secondary_cache_data_hits` | counter | count | - | Data block lookups served by the RocksDB secondary block cache. RocksDB ticker SECONDARY_CACHE_DATA_HITS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_secondary_cache_filter_hits` | counter | count | - | Filter block lookups served by the RocksDB secondary block cache. RocksDB ticker SECONDARY_CACHE_FILTER_HITS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_secondary_cache_hits` | counter | count | - | Total lookups served by the RocksDB secondary block cache. RocksDB ticker SECONDARY_CACHE_HITS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_secondary_cache_index_hits` | counter | count | - | Index block lookups served by the RocksDB secondary block cache. RocksDB ticker SECONDARY_CACHE_INDEX_HITS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_sim_block_cache_hit` | counter | count | - | Hits in the simulated block cache, a statistics-only cache RocksDB keeps only if configured. Stays 0 unless it is enabled. RocksDB ticker SIM_BLOCK_CACHE_HIT for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_sim_block_cache_miss` | counter | count | - | Misses in the simulated block cache. Stays 0 unless it is enabled. RocksDB ticker SIM_BLOCK_CACHE_MISS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. | Use rate() or increase() for activity; sum or max across nodes as fits. Compare with other tickers of the same <db>. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `rocksdb_<db>_persistent_cache_hit` | Number of block lookups served by the RocksDB persistent cache (RocksDB ticker PERSISTENT_CACHE_HIT). Stays 0 when no persistent cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_persistent_cache_miss` | Number of block lookups that missed the RocksDB persistent cache (RocksDB ticker PERSISTENT_CACHE_MISS). Stays 0 when no persistent cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_row_cache_hit` | Number of Get calls served from the RocksDB row cache (RocksDB ticker ROW_CACHE_HIT). Stays 0 when no row cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_row_cache_miss` | Number of Get calls that missed the row cache (RocksDB ticker ROW_CACHE_MISS). Stays 0 when no row cache is configured. Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). |
| `rocksdb_<db>_sim_block_cache_hit` | Hits in the simulated block cache, a statistics-only cache RocksDB keeps only if configured. Stays 0 unless it is enabled. RocksDB ticker SIM_BLOCK_CACHE_HIT for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |
| `rocksdb_<db>_sim_block_cache_miss` | Misses in the simulated block cache. Stays 0 unless it is enabled. RocksDB ticker SIM_BLOCK_CACHE_MISS for the <db> RocksDB (<db> is the database name); cumulative since the DB opened. |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
