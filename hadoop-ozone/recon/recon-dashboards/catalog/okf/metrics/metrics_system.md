---
type: Ozone Metric Group
title: Hadoop metrics system health
description: Snapshot and sink latency, queue size and dropped publishes of the Hadoop metrics system that feeds Prometheus, reported by every Ozone service.
tags:
- metrics
- prometheus
- sink
- monitoring
- all-services
x-ozone-group: metrics_system
x-ozone-services:
- datanode
- om
- recon
- s3g
- scm
x-ozone-prefixes:
- metrics_system_dropped_
- metrics_system_num_
- metrics_system_sink_
x-ozone-aliases:
- metrics system
- Prometheus sink
- dropped metrics
- sink queue
- metrics publish
- missing metrics
- scrape delay
- metrics sources
- metrics snapshot
- monitoring health
x-ozone-metrics: 10
x-ozone-review:
  reviewed: 10
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: num_ops of snapshot or publish as snapshot periods
  why: they count per source or per sink, not per period
  instead: use them only as rates of work, or read avg_time
x-ozone-prefer:
- For JVM health of the same service use jvm_metrics.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: MetricsSystemImpl
  resource: https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/impl/MetricsSystemImpl.java
  title: MetricsSystemImpl.java
---

# Overview

MetricsSystemImpl from hadoop-common keeps these stats for the metrics pipeline of each JVM; the Prometheus sink adapter adds the sink_prometheus entries. Every Ozone service exports the same names, with component and instance labels. snapshot is the time to collect one source, publish the time to enqueue a snapshot to one sink, and sink_prometheus the delay until the Prometheus sink has handled a snapshot, including queue wait. The num_active_* and num_all_* gauges count sources and sinks.

# Use for
* Detect a slow or overloaded Prometheus sink (queue size, dropped buffers)
* Metrics collection time per service
* Number of registered metric sources per service
* Explaining gaps or stale values in other dashboards

# Watch out
* Not: num_ops of snapshot or publish as snapshot periods. Why: they count per source or per sink, not per period. Instead: use them only as rates of work, or read avg_time.
* Prefer: For JVM health of the same service use jvm_metrics.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `metrics_system_dropped_pub_all` | counter | count | - | Metrics publishes dropped by all sinks: each time a sink queue rejected a snapshot, the count is added (MetricsSystemImpl:447). | increase() over a window; any non-zero value means a sink (such as Prometheus) is falling behind. | reviewed | MetricsSystemImpl.java:96 |
| `metrics_system_num_active_sinks` | gauge | count | - | Number of currently registered Hadoop metrics sinks. | Plot as is per node. | reviewed | MetricsSystemImpl.java:573 |
| `metrics_system_num_active_sources` | gauge | count | - | Number of currently registered metrics sources in this process. | Plot as is per node. | reviewed | MetricsSystemImpl.java:571 |
| `metrics_system_num_all_sinks` | gauge | count | - | Number of all sinks ever configured (active plus not yet started or removed ones tracked in allSinks). | Plot as is per node. | reviewed | MetricsSystemImpl.java:574 |
| `metrics_system_num_all_sources` | gauge | count | - | Number of sources registered with the metrics system, including ones registered before the system started monitoring. Unregistered sources are removed from this map too, so it is not a history of past sources. | Plot as is per node. | reviewed | MetricsSystemImpl.java:572 |
| `metrics_system_publish` | rate | ms | avg_time, num_ops | Time in milliseconds to hand one snapshot buffer to ONE sink adapter (publishStat.add inside the per-sink loop, MetricsSystemImpl:445). num_ops is publish-to-sink attempts, so it grows by the number of sinks per period; avg_time is the mean enqueue ms, not the sink's delivery time. | num_ops: rate(). avg_time: plot as is, never rate(); weight by rate(num_ops) to combine nodes. | reviewed | MetricsSystemImpl.java:95 |
| `metrics_system_sink_prometheus` | rate | ms | avg_time, num_ops | End-to-end latency in ms of the Prometheus sink adapter (Hadoop MetricsSinkAdapter, stat Sink_<sinkname>): from the snapshot record timestamp to after sink.flush(), so it includes time waiting in the sink queue. num_ops is snapshot buffers delivered to the sink (not individual records); avg_time is the mean ms. | num_ops: rate(). avg_time: plot as is per node, never rate(). | reviewed | MetricsSinkAdapter.java:82 |
| `metrics_system_sink_prometheus_dropped` | counter | count | - | Snapshot buffers the Prometheus sink adapter rejected because its queue was full or an immediate put timed out (MutableCounterInt, Sink_<sinkname>Dropped). Counts whole buffers, not records. | increase() over a window; non-zero means the sink is falling behind. | reviewed | MetricsSinkAdapter.java:83 |
| `metrics_system_sink_prometheus_qsize` | gauge | count | - | Current queue length of the Prometheus sink adapter (Hadoop MetricsSinkAdapter, name built at run time from sink name). Name implies a gauge. | Plot as is per node; sustained growth means the sink is slow. | reviewed | MetricsSinkAdapter.java:85 |
| `metrics_system_snapshot` | rate | ms | avg_time, num_ops | Time in milliseconds to collect one SOURCE's metrics (snapshotStat.add at MetricsSystemImpl:424 inside snapshotMetrics, called per source). num_ops is source snapshots (about sources x periods), not periods; avg_time is mean ms per source. | num_ops: rate(). avg_time: plot as is, never rate(). | reviewed | MetricsSystemImpl.java:94 |

# Examples

* Prometheus sink queue length per instance (unit `short`)

```promql
max by (instance) (metrics_system_sink_prometheus_qsize)
```

* Dropped Prometheus sink buffers, last hour (unit `short`)

```promql
sum by (component) (increase(metrics_system_sink_prometheus_dropped[1h]))
```

* Snapshot time per source, per instance (unit `ms`)

```promql
max by (instance) (metrics_system_snapshot_avg_time)
```

* Registered metric sources per service (unit `short`)

```promql
max by (component) (metrics_system_num_active_sources)
```

# See also
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [JVM heap, GC and threads per service](../topics/jvm-gc.md) - topic

# Sources

* [MetricsSystemImpl.java](https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/impl/MetricsSystemImpl.java)
