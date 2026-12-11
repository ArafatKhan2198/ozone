---
type: Ozone Metric Group
title: XceiverClient connection cache
description: Hit, miss, load and size statistics of the XceiverClientManager client connection cache, reported by every process that creates one (OM, DataNode, S3 Gateway).
tags:
- client
- cache
- xceiver
- om
- datanode
- s3g
x-ozone-group: cache_metrics
x-ozone-services:
- datanode
- om
- s3g
x-ozone-prefixes:
- cache_metrics_hit_
- cache_metrics_load_
- cache_metrics_miss_
x-ozone-aliases:
- XceiverClientManager
- client cache
- connection cache
- cache hit rate
- gRPC client pool
- Caffeine cache
- cache eviction
- cachename
- client connection reuse
x-ozone-metrics: 8
x-ozone-review:
  reviewed: 8
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: hit_rate as the recent hit ratio
  why: it is computed over the whole life of the cache
  instead: increase() of hit_count / (increase() of hit_count + increase() of miss_count)
- term: rate() on hit_count, miss_count, eviction_count
  why: they are typed as gauges (cumulative values)
  instead: increase() over the window
- term: avg() of hit_rate or size across cachename series
  why: every XceiverClientManager has its own cache, so an unweighted average hides the busy ones
  instead: chart per instance, or sum the increase() of hit and miss counts before dividing
x-ozone-prefer:
- For table caches in the OM and Recon use table_cache; this group is the client connection cache.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: CacheMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ozone/util/CacheMetrics.java
  title: CacheMetrics.java
---

# Overview

CacheMetrics wraps Caffeine cache stats. Its only user is XceiverClientManager (one cache per instance, label cachename XceiverClientManager@hash), so the series show how well DataNode client connections are reused in the OM, DataNode and S3 Gateway processes that read or write blocks. hit_count, miss_count, eviction_count and load_* counts are cumulative since cache creation but exported as gauges; hit_rate and miss_rate cover the whole life of the cache.

# Use for
* Client connection cache hit ratio per service
* Cache evictions (entries removed by the size limit or idle expiry)
* Number of cached client connections

# Watch out
* Not: hit_rate as the recent hit ratio. Why: it is computed over the whole life of the cache. Instead: increase() of hit_count / (increase() of hit_count + increase() of miss_count).
* Not: rate() on hit_count, miss_count, eviction_count. Why: they are typed as gauges (cumulative values). Instead: increase() over the window.
* Not: avg() of hit_rate or size across cachename series. Why: every XceiverClientManager has its own cache, so an unweighted average hides the busy ones. Instead: chart per instance, or sum the increase() of hit and miss counts before dividing.
* Prefer: For table caches in the OM and Recon use table_cache; this group is the client connection cache.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `cache_metrics_eviction_count` | gauge | count | - | Entries evicted from the Caffeine cache, from cache stats evictionCount. Cumulative since the cache was created, exposed as a gauge. One series per cache; the cache name is a tag. | Cumulative value: use increase() or delta() over a range per cache. Do not average across caches. | reviewed | CacheMetrics.java:75 |
| `cache_metrics_hit_count` | gauge | count | - | Lookups that returned a cached value, from cache stats hitCount. Cumulative since the cache was created, exposed as a gauge. One series per cache. | Cumulative value: use increase() or delta() over a range per cache. Hit ratio over a window: increase(hit) / (increase(hit) + increase(miss)). | reviewed | CacheMetrics.java:68 |
| `cache_metrics_hit_rate` | gauge | ratio | - | Fraction of lookups that were hits, from cache stats hitRate. Computed over the whole life of the cache, not a recent window. Value between 0 and 1. | Plot as is per cache; it moves slowly on a long-running process. For a recent hit ratio compute it from increase() of the hit and miss counts. Do not rate(). | reviewed | CacheMetrics.java:69 |
| `cache_metrics_load_exception_count` | gauge | count | - | Times the cache failed while loading a new value, from cache stats loadFailureCount. Cumulative since the cache was created. | Cumulative value: use increase() or delta() over a range per cache. | reviewed | CacheMetrics.java:72 |
| `cache_metrics_load_success_count` | gauge | count | - | Times the cache loaded a new value successfully, from cache stats loadSuccessCount. Cumulative since the cache was created. | Cumulative value: use increase() or delta() over a range per cache. | reviewed | CacheMetrics.java:74 |
| `cache_metrics_miss_count` | gauge | count | - | Lookups that did not find a cached value, from cache stats missCount. Cumulative since the cache was created, exposed as a gauge. One series per cache. | Cumulative value: use increase() or delta() over a range per cache. | reviewed | CacheMetrics.java:70 |
| `cache_metrics_miss_rate` | gauge | ratio | - | Fraction of lookups that were misses, from cache stats missRate. Computed over the whole life of the cache. Value between 0 and 1. | Plot as is per cache; it moves slowly on a long-running process. Do not rate(). | reviewed | CacheMetrics.java:70-71 |
| `cache_metrics_size` | gauge | count | - | Estimated number of entries currently in the cache, from cache estimatedSize. One series per cache; the cache name is a tag. The only registered cache is the XceiverClientManager client connection cache (tag XceiverClientManager@hash). | Plot as is per cache. Do not rate(). | reviewed | CacheMetrics.java:67 |

# Examples

* Connection cache hit ratio per instance (unit `percentunit`)

```promql
sum by (instance) (increase(cache_metrics_hit_count[10m])) / (sum by (instance) (increase(cache_metrics_hit_count[10m])) + sum by (instance) (increase(cache_metrics_miss_count[10m])))
```

* Evictions in the last 10 minutes per component (unit `short`)

```promql
sum by (component) (increase(cache_metrics_eviction_count[10m]))
```

* Cached client connections per instance (unit `short`)

```promql
sum by (instance) (cache_metrics_size)
```

# See also
* [Metadata table cache](table_cache.md) - related group
* [DataNode gRPC server and read executor](xceiver_server.md) - related group
* [OM locks and caches](../topics/om-locks-caches.md) - topic
* [RocksDB health per metadata DB](../topics/rocksdb-health.md) - topic

# Sources

* [CacheMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ozone/util/CacheMetrics.java)
