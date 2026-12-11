---
type: Ozone Monitoring Topic
title: RocksDB health per metadata DB
description: RocksDB write stalls, compaction backlog, block cache hit ratio, memtables and SST size per DB (om_db, scm_db, DataNode container DBs, Recon DBs), reported by OM, SCM, DataNode and Recon.
tags:
- rocksdb
- compaction
- stall
- cache
x-ozone-aliases:
- RocksDB
- write stall
- compaction backlog
- pending compaction
- block cache hit ratio
- memtable
- SST size
- om.db
- scm.db
- metadata DB slow
- LSM
x-ozone-groups:
  primary:
  - rocksdb
  secondary:
  - rdb_metrics
  - sst_file
  - managed_rocks
  - table_cache
  - cache_metrics
x-ozone-not:
- term: rate() on property gauges (pending_compaction_bytes, block_cache_usage, live_sst_files_size)
  why: point-in-time values, even if typed as counter
  instead: plot as is, max across nodes
- term: averaging write_stall percentile gauges across nodes or DBs
  why: percentiles cannot be averaged
  instead: max by (instance)
- term: fifo_*, remote_compact_* and row cache metrics
  why: the group pages say they stay 0 in Ozone (no remote compaction, FIFO and row cache not configured)
  instead: do not chart
status: draft
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Are writers to the OM or SCM metadata DB stalled by compaction or flush backlog
* Compaction backlog per DB
* Block cache hit ratio per DB
* SST size and estimated keys of om_db, scm_db, DataNode container DBs
* Any RocksDB corruption or error

# Key metrics
The `rocksdb_*` entries are unreviewed (medium confidence): say so on the dashboard. The other groups below are reviewed. `<db>` = `om_db`, `scm_db`, `ds_<uuid>_container_db`, `recon_container_key_db`, `recon_scm_db`. Per-table: `rocksdb_<db>_<table>_<property>`, e.g. `rocksdb_om_db_keytable_live_sst_files_size`.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Write stall time | `rocksdb_<db>_stall_micros` (us counter) | [Compaction and stalls](../metrics/rocksdb/compaction-stalls.md) | `rate()` per instance |
| Longest stalls (since DB statistics start) | `rocksdb_<db>_write_stall_percentile99`, `_max` (us) | same | `max by (instance)`; lifetime histogram, not a recent window |
| Compaction backlog | `rocksdb_<db>_estimate_pending_compaction_bytes` | same | gauge |
| Cache hit ratio | `rocksdb_<db>_block_cache_hit`, `_block_cache_miss` | [Block cache](../metrics/rocksdb/block-cache.md) | rate hit / (hit + miss) |
| Cache fill | `rocksdb_<db>_block_cache_usage`, `_capacity` | same | usage / capacity |
| Memtables | `rocksdb_<db>_cur_size_all_mem_tables`, `_num_immutable_mem_table` | [Memtable and flush](../metrics/rocksdb/memtable-flush.md) | gauges |
| SST size, keys, L0 | `rocksdb_<db>_live_sst_files_size`, `_estimate_num_keys`, `_num_files_at_level0` | [SST files](../metrics/rocksdb/sst-files-levels.md) | gauges |
| Errors | `rocksdb_<db>_block_checksum_mismatch_count`, `_error_handler_bg_error_count` | [Errors](../metrics/rocksdb/errors.md) | `increase()` |
| Per table | `rocksdb_<db>_<table>_*` | [Per-table](../metrics/rocksdb/cf-properties.md) | gauges |
| Point reads | `rdb_metrics_num_db_key_gets` | [RocksDB access counters](../metrics/rdb_metrics.md) | `rate()` per instance |
| Snapshot SST pruning | `sst_file_pruning_metrics_data_metadata_om_db_prune_queue_size` | [OM snapshot SST pruning](../metrics/sst_file.md) | gauge |
| Native leaks | `managed_rocks_object_metrics_total_leak_objects` | [Managed RocksDB leaks](../metrics/managed_rocks.md) | `increase()`, should be 0 |
| OM table cache | `table_cache_metrics_hit_count`, `_miss_count` | [Table cache](../metrics/table_cache.md) | rate ratio by `tablename` |
| Client connection cache | `cache_metrics_hit_count`, `_miss_count` | [Connection cache](../metrics/cache_metrics.md) | `increase()` ratio |

# Panels to build
* Stall rate, pending compaction, cache hit ratio, SST size per DB.

# Examples
* OM write stall time per second (us)
```promql
sum by (instance) (rate(rocksdb_om_db_stall_micros[1m]))
```
* SCM pending compaction bytes
```promql
max by (instance) (rocksdb_scm_db_estimate_pending_compaction_bytes)
```
* OM block cache hit ratio
```promql
sum by (instance) (rate(rocksdb_om_db_block_cache_hit[5m])) / (sum by (instance) (rate(rocksdb_om_db_block_cache_hit[5m])) + sum by (instance) (rate(rocksdb_om_db_block_cache_miss[5m])))
```
* DataNode container DB pending compaction, all volumes
```promql
{__name__=~"rocksdb_ds_.*_container_db_estimate_pending_compaction_bytes"}
```
* OM background errors, 1 hour
```promql
sum by (instance) (increase(rocksdb_om_db_error_handler_bg_error_count[1h]))
```

# Watch out
* The `rocksdb_*` metrics are unreviewed (medium confidence); use them as indicators of what RocksDB reports, not as proof of a fault.
* Zero stalls and flat counters on an idle cluster are normal.
* The DataNode container DB name contains a uuid, so match with a `__name__` regex, not a fixed name.

# See also
* [RocksDB metadata store](../metrics/rocksdb/index.md) - all RocksDB pages
