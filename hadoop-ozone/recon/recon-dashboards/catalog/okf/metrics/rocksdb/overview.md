---
type: Ozone Metric Group
title: RocksDB metadata store
description: 'RocksDB statistics and properties per metadata DB (om_db, scm_db, DataNode container DBs, Recon DBs), reported by OM, SCM, DataNode and Recon: stalls, compaction, caches, reads, writes.'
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
x-ozone-prefixes: []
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
x-ozone-metrics: 745
x-ozone-review:
  reviewed: 0
  low_confidence: 19
  unresolved: 0
  never_update: 23
x-ozone-not:
- term: average the percentile gauges across nodes or DBs
  why: percentiles cannot be averaged
  instead: chart per instance and DB, or max by (instance)
- term: rate() on property gauges such as block_cache_usage or compaction_pending
  why: they are point-in-time values even when Prometheus types them as counter
  instead: plot as is, max across nodes
- term: chart sentinel and unconfigured-feature metrics (ticker_enum_max, row_cache, fifo, remote_compact, txn_*)
  why: they stay 0 in Ozone
  instead: see never_update
- term: histogram max or percentile gauges as recent latency
  why: RocksDB computes them over the lifetime of the Statistics object, not a recent window
  instead: read the histogram as a lifetime distribution; use rate() of a ticker counter for current activity
x-ozone-prefer:
- For OM request latency use om_performance; this group shows only what RocksDB itself measures.
- For OM snapshot SST pruning see sst_file, for DB checkpoints see db_checkpoint, and for Ozone point-read counters see rdb_metrics.
status: draft
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---


# Overview

Each Ozone RocksDB instance (OM om_db, SCM scm_db, DataNode container DBs, Recon DBs) is wrapped by RocksDBStoreMetrics, which exports the RocksDB Statistics object and DB properties as Hadoop metrics. <db> in the catalog key is the DB name, for example om_db. Tickers are exported as counters (rate them). Each histogram is exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from RocksDB's histogram over the lifetime of the Statistics object, not a recent window. DB properties are read from RocksDB at collection time: they are point-in-time values although exported as counters. For most properties the DB-level value is the sum over column families (not for mem_table_flush_pending, compaction_pending and base_level). The same properties also appear once per column family (table) as rocksdb_<db>_<table>_<property>, 14 properties per table. The per-column-family entries are medium confidence and have not been independently reviewed.

# Use for
* Is the OM or SCM metadata store stalling writers (stall_micros, write_stall)
* Block cache hit ratio and cache memory use
* Compaction backlog (estimate_pending_compaction_bytes) and flush activity
* DB read and write latency percentiles (db_get, db_write)
* Which table (column family) is large or has pending compaction

# Watch out
* Not: average the percentile gauges across nodes or DBs. Why: percentiles cannot be averaged. Instead: chart per instance and DB, or max by (instance).
* Not: rate() on property gauges such as block_cache_usage or compaction_pending. Why: they are point-in-time values even when Prometheus types them as counter. Instead: plot as is, max across nodes.
* Not: chart sentinel and unconfigured-feature metrics (ticker_enum_max, row_cache, fifo, remote_compact, txn_*). Why: they stay 0 in Ozone. Instead: see never_update.
* Not: histogram max or percentile gauges as recent latency. Why: RocksDB computes them over the lifetime of the Statistics object, not a recent window. Instead: read the histogram as a lifetime distribution; use rate() of a ticker counter for current activity.
* Prefer: For OM request latency use om_performance; this group shows only what RocksDB itself measures.
* Prefer: For OM snapshot SST pruning see sst_file, for DB checkpoints see db_checkpoint, and for Ozone point-read counters see rdb_metrics.

# Pages

* [Per-column-family properties](cf-properties.md) - Per-table (column family) RocksDB gauges such as estimated keys, live SST size, memtable size, pending compaction and block cache usage. (493 metrics)
* [RocksDB errors and corruption](errors.md) - Background error handler, async read error, corruption, checksum mismatch, file error and merge failure counters, plus two always-0 sentinels (ticker_enum_max, histogram_enum_max). (17 metrics)
* [RocksDB block cache](block-cache.md) - Block cache hits, misses, usage and capacity, split by data, index and filter blocks, plus row and secondary caches. (44 metrics)
* [RocksDB read hits, bloom filters, seek filters](read-hits-and-filters.md) - Where reads are served (memtable, level 0, 1, 2+), bloom filter effectiveness and last-level versus other-level read and seek stats. (27 metrics)
* [RocksDB memtable and flush](memtable-flush.md) - Memtable sizes, immutable memtable count and flush time and bytes for the whole DB. (10 metrics)
* [RocksDB compaction and write stalls](compaction-stalls.md) - Compaction bytes, time, dropped keys, pending compaction bytes, and write stall time. (37 metrics)
* [RocksDB compression and checksums](compression-checksums.md) - Block compression and decompression counts, bytes and time, and block checksum computations. (16 metrics)
* [RocksDB iterators and seeks](iterators.md) - Iterators created and deleted, DB seek time, seek, next and prev counts, bytes read through iterators and reseeks. (12 metrics)
* [RocksDB write path and WAL](write-path-wal.md) - Keys and bytes written, DB write time, WAL bytes and syncs, write batching, transactions and sync time. (25 metrics)
* [RocksDB read path](read-path.md) - Get and MultiGet time, bytes and keys read, file read time, prefetch and readahead, async IO, superversion and table open, file opens. (43 metrics)
* [RocksDB SST files and levels](sst-files-levels.md) - Live SST size, files and bytes per level, estimated keys, table reader memory, tiered (hot, warm, cold) file reads, trash-queue file deletion and backup bytes read and written. (21 metrics)

# Examples

* OM write stall, microseconds stalled per second (unit `us`)

```promql
sum by (instance) (rate(rocksdb_om_db_stall_micros[1m]))
```

* OM longest write stall since statistics start, per OM (unit `us`)

```promql
max by (instance) (rocksdb_om_db_write_stall_max)
```

* OM block cache hit ratio (unit `percentunit`)

```promql
sum by (instance) (rate(rocksdb_om_db_block_cache_hit[5m])) / (sum by (instance) (rate(rocksdb_om_db_block_cache_hit[5m])) + sum by (instance) (rate(rocksdb_om_db_block_cache_miss[5m])))
```

* OM pending compaction bytes (unit `bytes`)

```promql
rocksdb_om_db_estimate_pending_compaction_bytes
```

# See also
* [RocksDB access counters](../rdb_metrics.md) - related group
* [OM snapshot SST pruning](../sst_file.md) - related group
* [Managed RocksDB object leaks](../managed_rocks.md) - related group
* [Metadata table cache](../table_cache.md) - related group
* [DB checkpoint servlet](../db_checkpoint.md) - related group
* [OM locks and caches](../../topics/om-locks-caches.md) - topic
* [RocksDB health per metadata DB](../../topics/rocksdb-health.md) - topic
