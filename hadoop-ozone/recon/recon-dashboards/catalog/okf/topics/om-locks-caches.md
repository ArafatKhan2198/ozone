---
type: Ozone Monitoring Topic
title: OM locks and caches
description: OM lock wait and hold time, table cache hit ratio and size, RocksDB block cache and other caches that explain slow Ozone Manager requests; reported by each OM.
tags:
- om
- lock
- cache
- contention
- hit-ratio
x-ozone-aliases:
- OM lock
- lock contention
- lock wait
- lock hold
- table cache
- cache hit ratio
- cache miss
- OM block cache
- snapshot cache
- connection cache
x-ozone-groups:
  primary:
  - om_lock
  - table_cache
  secondary:
  - cache_metrics
  - om_performance
  - rocksdb
x-ozone-not:
- term: avg_time of a lock stat as exact latency
  why: samples are truncated to whole ms, so sub-millisecond waits count as 0
  instead: treat any avg_time above 0 as a contention signal
- term: raw table_cache hit_count or miss_count as current activity
  why: they are cumulative since start
  instead: rate() or increase(); ratio = hit rate / (hit rate + miss rate)
- term: sum across tables as the cache size
  why: each table has its own cache and limit
  instead: chart per tablename and use topk()
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is the OM suffering lock contention (long waits or long holds)?
* What is the cache hit ratio of each OM table?
* Which table caches are biggest?
* How effective is the OM RocksDB block cache?
* How often does a key lookup force a container location cache refresh?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Write lock wait, hold | `om_lock_metrics_write_lock_waiting_time_avg_time`, `_write_lock_held_time_avg_time` | [OM lock wait and hold time](../metrics/om_lock.md) | `max by (instance)`, `ms`, with `{component="om"}` |
| Read lock wait | `om_lock_metrics_read_lock_waiting_time_avg_time` | [OM lock wait and hold time](../metrics/om_lock.md) | `max by (instance)`, `ms` |
| Lock acquisitions per second | `om_lock_metrics_write_lock_waiting_time_num_ops` | [OM lock wait and hold time](../metrics/om_lock.md) | `sum by (instance) (rate(...[1m]))` |
| Table cache hit ratio | `table_cache_metrics_hit_count`, `table_cache_metrics_miss_count` (label `tablename`) | [RocksDB table cache](../metrics/table_cache.md) | rate hit / (hit + miss) per table |
| Table cache entries, iterations | `table_cache_metrics_size`, `table_cache_metrics_iteration_count` | [RocksDB table cache](../metrics/table_cache.md) | `topk(10, max by (tablename))`; `rate()` |
| Container location cache refresh | `om_performance_metrics_force_container_cache_refresh_avg_time` | [OM request latency breakdown](../metrics/om_performance.md) | per OM; fraction of getKeyInfo calls (0/1 flag) |
| Block cache hits, misses, usage | `rocksdb_<db>_block_cache_hit`, `_block_cache_miss`, `_block_cache_usage` (db `om_db`) | [RocksDB block cache](../metrics/rocksdb/block-cache.md) | `increase()`; usage gauge |
| Client connection cache | `cache_metrics_hit_count`, `cache_metrics_miss_count`, `cache_metrics_size` | [XceiverClient connection cache](../metrics/cache_metrics.md) | `increase()` ratio per instance, `{component="om"}` (DataNode and S3 Gateway export it too) |

# Panels to build
* Lock wait and hold per OM (timeseries, `ms`), write lock acquisitions per second (`ops`).
* Table cache hit ratio per table (timeseries, `percentunit`), largest table caches (bars, `short`).
* RocksDB block cache hit ratio per OM (timeseries, `percentunit`).

# Examples
* Write lock waiting time per OM
```promql
max by (instance) (om_lock_metrics_write_lock_waiting_time_avg_time{component="om"})
```
* Write lock held time per OM
```promql
max by (instance) (om_lock_metrics_write_lock_held_time_avg_time{component="om"})
```
* Write lock acquisitions per second per OM
```promql
sum by (instance) (rate(om_lock_metrics_write_lock_waiting_time_num_ops{component="om"}[1m]))
```
* Table cache hit ratio per table
```promql
sum by (tablename) (rate(table_cache_metrics_hit_count{component="om"}[5m])) / (sum by (tablename) (rate(table_cache_metrics_hit_count{component="om"}[5m])) + sum by (tablename) (rate(table_cache_metrics_miss_count{component="om"}[5m])))
```
* Largest table caches
```promql
topk(10, max by (tablename) (table_cache_metrics_size{component="om"}))
```
* OM RocksDB block cache hits per second per OM
```promql
sum by (instance) (rate(rocksdb_om_db_block_cache_hit{component="om"}[5m]))
```

# Watch out
* Idle OM: the hit ratio is 0/0 (NaN) and flat counters are not broken.
* The lock series are also exported by Recon; filter `component="om"`.
* `cache_metrics_*` is the client connection cache (XceiverClientManager), not an OM metadata cache; its hit_count and miss_count are gauges, use `increase()`.
* The block cache row rests on unreviewed entries. The OM snapshot DB cache size is `om_metrics_num_snapshot_cache_size`.

# See also
* [OM request rates and latency](om-request-rates-latency.md) - request latency that locks add to
* [OM snapshots](om-snapshots.md) - snapshot DB cache
