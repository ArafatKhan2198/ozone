---
type: Ozone Metric Group
title: Managed RocksDB object leaks
description: Counters of native RocksDB objects created and objects leaked without close, a native memory leak detector. Reported by every service that uses RocksDB (OM, SCM, DataNode, Recon).
tags:
- rocksdb
- leak
- native
- memory
x-ozone-group: managed_rocks
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- managed_rocks_object_
x-ozone-aliases:
- RocksDB leak
- native memory leak
- managed object
- ManagedRocksObjectMetrics
- unclosed RocksObject
- leaked objects
- off-heap leak
- RocksDB native object
- GC without close
x-ozone-metrics: 2
x-ozone-review:
  reviewed: 2
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: total_managed_objects as live objects
  why: it is the total created since start, not currently alive
  instead: use only for creation rate
x-ozone-prefer:
- For RocksDB read counters use rdb_metrics; for engine internals use rocksdb.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ManagedRocksObjectMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/managed-rocksdb/src/main/java/org/apache/hadoop/hdds/utils/db/managed/ManagedRocksObjectMetrics.java
  title: ManagedRocksObjectMetrics.java
---

# Overview

ManagedRocksObjectMetrics counts native RocksDB wrapper objects created (total_managed_objects) and those that were garbage collected without being closed (total_leak_objects). Both are updated in each service JVM that wraps RocksDB. The leak counter should always stay 0.

# Use for
* Alert on any managed RocksDB object leak
* Rate of native object creation per service

# Watch out
* Not: total_managed_objects as live objects. Why: it is the total created since start, not currently alive. Instead: use only for creation rate.
* Prefer: For RocksDB read counters use rdb_metrics; for engine internals use rocksdb.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `managed_rocks_object_metrics_total_leak_objects` | counter | count | - | Managed RocksDB native objects that were garbage collected without being closed. Incremented by increaseLeakObject. Should stay 0; any increase is a native memory leak bug. | Alert on increase() > 0 over a window; sum across nodes of the same service is fine. | reviewed | ManagedRocksObjectMetrics.java:42 |
| `managed_rocks_object_metrics_total_managed_objects` | counter | count | - | Total managed RocksDB native objects created since process start (increaseManagedObject). Not the number currently alive. | rate() for object creation churn; do not read as a live object count. | reviewed | ManagedRocksObjectMetrics.java:45 |

# Examples

* Leaked managed RocksDB objects in the last hour (unit `short`)

```promql
sum by (component, instance) (increase(managed_rocks_object_metrics_total_leak_objects[1h]))
```

* Managed object creation per second per component (unit `ops`)

```promql
sum by (component) (rate(managed_rocks_object_metrics_total_managed_objects[5m]))
```

# See also
* [RocksDB access counters](rdb_metrics.md) - related group
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [RocksDB health per metadata DB](../topics/rocksdb-health.md) - topic

# Sources

* [ManagedRocksObjectMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/managed-rocksdb/src/main/java/org/apache/hadoop/hdds/utils/db/managed/ManagedRocksObjectMetrics.java)
