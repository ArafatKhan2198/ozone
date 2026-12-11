---
type: Ozone Metric Group
title: Metadata table cache
description: Hit, miss, iteration and size of the in-memory cache Ozone keeps in front of each RocksDB metadata table, reported by the OM and by Recon with one series per table.
tags:
- om
- recon
- cache
- table
- metadata
x-ozone-group: table_cache
x-ozone-services:
- om
- recon
x-ozone-prefixes:
- table_cache_metrics_
x-ozone-aliases:
- table cache
- cache hit ratio
- cache miss
- OM cache
- full table cache
- partial table cache
- bucketTable cache
- keyTable cache
- metadata cache
- cache size
- tableName
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: raw hit_count or miss_count as current activity
  why: they are cumulative since start
  instead: rate() or increase(); ratio = hit rate / (hit rate + miss rate)
x-ozone-prefer:
- For the XceiverClientManager client connection cache use cache_metrics; this group is metadata table caches.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: TableCacheMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/TableCacheMetrics.java
  title: TableCacheMetrics.java
---

# Overview

TableCacheMetrics registers gauges over the CacheStats of each metadata table cache (in the OM and in Recon). The tablename label carries the table, for example bucketTable or keyTable. hit_count, miss_count and iteration_count are cumulative since process start although they are exported as gauges. size is the current number of cached entries.

# Use for
* Cache hit ratio per OM table
* Number of cached entries per table
* Tables whose cache is iterated often
* Compare the OM cache with the Recon cache

# Watch out
* Not: raw hit_count or miss_count as current activity. Why: they are cumulative since start. Instead: rate() or increase(); ratio = hit rate / (hit rate + miss rate).
* Prefer: For the XceiverClientManager client connection cache use cache_metrics; this group is metadata table caches.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `table_cache_metrics_hit_count` | counter | count | - | Times a table cache lookup returned a cached value. Table is given by the tableName tag; values read from the cache at snapshot time. | Typed gauge but monotonic cumulative value from CacheStats; use rate()/increase() on it (treat as counter, handle resets on restart). Per table tag. | reviewed | TableCacheMetrics.java:58 |
| `table_cache_metrics_iteration_count` | counter | count | - | Times the table cache was iterated. Table is given by the tableName tag; values read from the cache at snapshot time. | Typed gauge but monotonic cumulative value from CacheStats; use rate()/increase() on it (treat as counter, handle resets on restart). Per table tag. | reviewed | TableCacheMetrics.java:58 |
| `table_cache_metrics_miss_count` | counter | count | - | Times a requested value was not in the table cache. Table is given by the tableName tag; values read from the cache at snapshot time. | Typed gauge but monotonic cumulative value from CacheStats; use rate()/increase() on it (treat as counter, handle resets on restart). Per table tag. | reviewed | TableCacheMetrics.java:58 |
| `table_cache_metrics_size` | gauge | count | - | Current number of entries in the table cache. Table is given by the tableName tag; values read from the cache at snapshot time. | Plot as is per table tag; sum or max across nodes. | reviewed | TableCacheMetrics.java:58 |

# Examples

* Table cache hit ratio per table on the OM (unit `percentunit`)

```promql
sum by (tablename) (rate(table_cache_metrics_hit_count{component="om"}[5m])) / (sum by (tablename) (rate(table_cache_metrics_hit_count{component="om"}[5m])) + sum by (tablename) (rate(table_cache_metrics_miss_count{component="om"}[5m])))
```

* Largest table caches (unit `short`)

```promql
topk(10, max by (tablename) (table_cache_metrics_size{component="om"}))
```

* Cache misses per second per table (unit `ops`)

```promql
sum by (tablename) (rate(table_cache_metrics_miss_count{component="om"}[5m]))
```

# See also
* [XceiverClient connection cache](cache_metrics.md) - related group
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [RocksDB access counters](rdb_metrics.md) - related group
* [OM locks and caches](../topics/om-locks-caches.md) - topic
* [RocksDB health per metadata DB](../topics/rocksdb-health.md) - topic

# Sources

* [TableCacheMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/TableCacheMetrics.java)
