---
type: Ozone Metric Group
title: Netty direct memory
description: Used and maximum off-heap (direct) memory of the shaded Netty allocator used by Ratis and gRPC, reported by every service that loads it.
tags:
- netty
- memory
- direct-memory
- off-heap
- ratis
x-ozone-group: netty_metrics
x-ozone-services:
- datanode
- om
- s3g
- scm
x-ozone-prefixes:
- netty_metrics_max_
- netty_metrics_used_
x-ozone-aliases:
- direct memory
- off-heap memory
- Netty memory
- OutOfDirectMemoryError
- direct buffer
- Netty allocator
- off heap
- ratis memory
x-ozone-metrics: 2
x-ozone-review:
  reviewed: 2
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: used_direct_mem / max_direct_mem without filtering -1
  why: -1 means unavailable and breaks the ratio
  instead: filter used >= 0 and max > 0 first
x-ozone-prefer:
- For heap and non-heap JVM memory use jvm_metrics.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: NettyMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/NettyMetrics.java
  title: NettyMetrics.java
---

# Overview

NettyMetrics reads the shaded Netty PlatformDependent counters of the ratis-thirdparty Netty used by Ratis and gRPC. used_direct_mem is the direct memory currently reserved, max_direct_mem the limit resolved once at startup. Both are gauges in bytes, per instance, with the component label of the reporting service. A value of -1 means the counter is not available.

# Use for
* Direct memory pressure per node
* Spotting a direct-memory leak (steady growth of used)
* Used versus max direct memory

# Watch out
* Not: used_direct_mem / max_direct_mem without filtering -1. Why: -1 means unavailable and breaks the ratio. Instead: filter used >= 0 and max > 0 first.
* Prefer: For heap and non-heap JVM memory use jvm_metrics.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `netty_metrics_max_direct_mem` | gauge | bytes | - | Maximum direct (off-heap) memory Netty may use in bytes, resolved once at startup from the ratis-thirdparty netty maxDirectMemory property, then -XX:MaxDirectMemorySize, then max heap. | Plot as is per node; compare against netty_metrics_used_direct_mem. | reviewed | NettyMetrics.java:57 |
| `netty_metrics_used_direct_mem` | gauge | bytes | - | Direct memory in bytes currently used by the default shaded Netty allocator (used by Ratis and gRPC). Value is -1 if the allocator does not expose metrics. | Plot as is per node; ratio to max_direct_mem for pressure. Filter out -1. | reviewed | NettyMetrics.java:56 |

# Examples

* Direct memory used per instance (unit `bytes`)

```promql
max by (instance) (netty_metrics_used_direct_mem)
```

* Direct memory used percent of max (unit `percentunit`)

```promql
(netty_metrics_used_direct_mem >= 0) / (netty_metrics_max_direct_mem > 0)
```

# See also
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic

# Sources

* [NettyMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/NettyMetrics.java)
