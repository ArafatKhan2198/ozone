---
type: Ozone Metric Group
title: DataNode request dispatcher
description: Request rate, in-flight requests and mean latency per command type processed by the DataNode HddsDispatcher.
tags:
- datanode
- dispatcher
- latency
- requests
x-ozone-group: hdds_dispatcher
x-ozone-services:
- datanode
x-ozone-prefixes:
- hdds_dispatcher_concurrency
- hdds_dispatcher_counter
- hdds_dispatcher_time
x-ozone-aliases:
- dispatcher latency
- in-flight requests
- request concurrency
- ReadChunk latency
- WriteChunk latency
- DataNode request rate
- command type latency
- HddsDispatcher
- datanode load
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: plot hdds_dispatcher_time raw
  why: it is a cumulative sum of milliseconds, not a latency
  instead: rate(time) / rate(counter) by type
- term: rate() on hdds_dispatcher_concurrency
  why: Prometheus types it as counter but the value goes up and down
  instead: plot it as a gauge
x-ozone-prefer:
- For per-operation byte counts, latency stats and short-circuit reads use storage_container; for the disk-level view use volume_io.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: HddsDispatcher
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/HddsDispatcher.java
  title: HddsDispatcher.java
- id: ProtocolMessageMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java
  title: ProtocolMessageMetrics.java
---

# Overview

HddsDispatcher, the entry point for all container commands on a DataNode, updates these metrics around each request. hdds_dispatcher_counter and hdds_dispatcher_time are per command type (tag type, for example ReadChunk, WriteChunk); the time is a cumulative sum of durations in milliseconds, so latency is time divided by count. hdds_dispatcher_concurrency has no type tag and is the number of requests being processed now. No percentile or avg_time gauge exists in this group.

# Use for
* Requests per second by command type per DataNode
* Mean latency by command type per DataNode
* In-flight requests per DataNode

# Watch out
* Not: plot hdds_dispatcher_time raw. Why: it is a cumulative sum of milliseconds, not a latency. Instead: rate(time) / rate(counter) by type.
* Not: rate() on hdds_dispatcher_concurrency. Why: Prometheus types it as counter but the value goes up and down. Instead: plot it as a gauge.
* Prefer: For per-operation byte counts, latency stats and short-circuit reads use storage_container; for the disk-level view use volume_io.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `hdds_dispatcher_concurrency` | gauge | count | - | Number of datanode client protocol requests being processed by HddsDispatcher right now. Emitted as a counter in Prometheus but the value goes up and down, so treat it as a gauge. No type tag. | Plot as is per datanode (avg/max across nodes). Do not rate() it even though Prometheus types it as counter. | reviewed | ProtocolMessageMetrics.java:50 |
| `hdds_dispatcher_counter` | counter | ops | - | Counter: requests completed by HddsDispatcher, one series per command type (tag type = datanode client protocol Type, e.g. ReadChunk, WriteChunk). Counted when the measured request finishes. | rate() by type; sum across datanodes. Divide rate(hdds_dispatcher_time) by rate(hdds_dispatcher_counter) for mean latency. | reviewed | ProtocolMessageMetrics.java:48 |
| `hdds_dispatcher_time` | counter | ms | - | Counter: cumulative sum of request durations in milliseconds (Time.monotonicNow differences), per command type tag. Not a latency by itself. | Mean latency = rate(hdds_dispatcher_time[5m]) / rate(hdds_dispatcher_counter[5m]) by type. Never plot raw. | reviewed | ProtocolMessageMetrics.java:49 |

# Examples

* Requests per second by command type (unit `ops`)

```promql
sum by (type) (rate(hdds_dispatcher_counter[1m]))
```

* Mean latency by command type (unit `ms`)

```promql
sum by (type) (rate(hdds_dispatcher_time[5m])) / sum by (type) (rate(hdds_dispatcher_counter[5m]))
```

* In-flight requests per DataNode (unit `short`)

```promql
max by (instance) (hdds_dispatcher_concurrency)
```

# See also
* [DataNode container operations](storage_container.md) - related group
* [DataNode gRPC server and read executor](xceiver_server.md) - related group
* [DataNode Ratis state machine](csm_metrics.md) - related group
* [DataNode disk read and write IO](volume_io.md) - related group

# Sources

* [HddsDispatcher.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/HddsDispatcher.java)
* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
