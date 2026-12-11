---
type: Ozone Metric Group
title: JVM memory, GC, threads, CPU
description: Heap, non-heap, garbage collection, thread-state and CPU load of each Ozone JVM, reported by every service (OM, SCM, DataNode, S3 Gateway, Recon); pick one service with the component label.
tags:
- jvm
- memory
- gc
- threads
- cpu
- all-services
x-ozone-group: jvm_metrics
x-ozone-services:
- datanode
- om
- recon
- s3g
- scm
x-ozone-prefixes:
- jvm_metrics_gc_
- jvm_metrics_mem_
- jvm_metrics_threads_
x-ozone-aliases:
- GC pause
- GC time
- heap
- heap used
- memory
- garbage collection
- threads
- thread count
- CPU
- CPU load
- non-heap
- G1
x-ozone-metrics: 24
x-ozone-review:
  reviewed: 24
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: jvm_metrics_mem_* with the bytes unit
  why: the values are MiB
  instead: use the Grafana unit mbytes (MiB), or multiply by 1048576
- term: jvm_metrics_mem_heap_max_m or mem_non_heap_max_m as a divisor without a filter
  why: they are -1 when the max is undefined
  instead: filter > 0 before used/max
- term: sum of jvm_metrics_* across components
  why: all services report the same names, so the total mixes OM, SCM, DataNode and others
  instead: filter or group by component and instance
- term: jvm_metrics_cpu_* negative values
  why: negative means the load is not available
  instead: filter >= 0
x-ozone-prefer:
- For off-heap Netty memory use netty_metrics; this group is heap and non-heap only.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: JvmMetrics
  resource: https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/source/JvmMetrics.java
  title: JvmMetrics.java
- id: CpuMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/CpuMetrics.java
  title: CpuMetrics.java
---

# Overview

JvmMetrics from hadoop-common for memory, GC and thread counts, plus Ozone's CpuMetrics for the cpu_* gauges. Every Ozone service registers the same names, so each series carries component, instance, processname and hostname labels. GC counters exist as a total over all collectors and as one counter per collector (G1 Young Generation, G1 Old Generation, G1 Concurrent GC); the per-collector names depend on the GC in use. Memory values are in MiB, not bytes. Thread gauges count Java threads by state at publish time. CPU gauges are fractions from 0 to 1 and can be negative when the JVM cannot read the load.

# Use for
* Heap used versus max for one service
* GC time and GC rate per service (pause pressure)
* Thread count by state per service
* JVM and host CPU load per node
* Non-heap and metaspace growth

# Watch out
* Not: jvm_metrics_mem_* with the bytes unit. Why: the values are MiB. Instead: use the Grafana unit mbytes (MiB), or multiply by 1048576.
* Not: jvm_metrics_mem_heap_max_m or mem_non_heap_max_m as a divisor without a filter. Why: they are -1 when the max is undefined. Instead: filter > 0 before used/max.
* Not: sum of jvm_metrics_* across components. Why: all services report the same names, so the total mixes OM, SCM, DataNode and others. Instead: filter or group by component and instance.
* Not: jvm_metrics_cpu_* negative values. Why: negative means the load is not available. Instead: filter >= 0.
* Prefer: For off-heap Netty memory use netty_metrics; this group is heap and non-heap only.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `jvm_metrics_cpu_available_processors` | gauge | count | - | Number of processors available to the JVM (OperatingSystemMXBean.getAvailableProcessors). Registered by Ozone CpuMetrics, not Hadoop JvmMetrics. | Plot as is per node. Do not rate(). | reviewed | CpuMetrics.java |
| `jvm_metrics_cpu_jvm_load` | gauge | ratio | - | Recent CPU load of the JVM process as a fraction of total CPU (0.0 to 1.0, all cores combined), from com.sun.management OperatingSystemMXBean.getProcessCpuLoad(). Negative if unavailable. | Plot as is per node (multiply by 100 for percent); avg or max across nodes. Do not rate(). Ignore negative values. | reviewed | CpuMetrics.java |
| `jvm_metrics_cpu_system_load` | gauge | ratio | - | Recent CPU load of the whole host as a fraction of total CPU (0.0 to 1.0), from getSystemCpuLoad(). Negative if unavailable. | Plot as is per node (multiply by 100 for percent); avg or max across nodes. Do not rate(). Ignore negative values. | reviewed | CpuMetrics.java |
| `jvm_metrics_gc_count` | counter | count | - | Total number of GCs since process start, summed over all collectors (ZGC Cycles beans skipped). | rate() or increase() per node. Sum across nodes only after rate(). | reviewed | JvmMetrics.java:180-199 |
| `jvm_metrics_gc_count_g1_concurrent_gc` | counter | count | - | Number of collections by the 'G1 Concurrent GC' collector since process start. Name is built at run time from the collector bean name, so it only exists for that GC. Part of `jvm_metrics_gc_count`. | rate() or increase() per node. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_gc_count_g1_old_generation` | counter | count | - | Number of collections by the 'G1 Old Generation' collector since process start. Name is built at run time from the collector bean name, so it only exists for that GC. Part of `jvm_metrics_gc_count`. | rate() or increase() per node. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_gc_count_g1_young_generation` | counter | count | - | Number of collections by the 'G1 Young Generation' collector since process start. Name is built at run time from the collector bean name, so it only exists for that GC. Part of `jvm_metrics_gc_count`. | rate() or increase() per node. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_gc_time_millis` | counter | ms | - | Total time spent in GC since process start, summed over all collectors, in milliseconds. It is the collector's approximate accumulated time. | rate() gives ms of GC per second (divide by 1000 for fraction of time). Divide by rate of gc_count for mean pause. | reviewed | JvmMetrics.java:180-199 |
| `jvm_metrics_gc_time_millis_g1_concurrent_gc` | counter | ms | - | Accumulated time in the 'G1 Concurrent GC' collector since process start, in milliseconds. Name is built at run time from the collector bean name. Part of `jvm_metrics_gc_time_millis`. | rate() per node. Divide by rate of the matching gc_count for mean time per collection. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_gc_time_millis_g1_old_generation` | counter | ms | - | Accumulated time in the 'G1 Old Generation' collector since process start, in milliseconds. Name is built at run time from the collector bean name. Part of `jvm_metrics_gc_time_millis`. | rate() per node. Divide by rate of the matching gc_count for mean time per collection. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_gc_time_millis_g1_young_generation` | counter | ms | - | Accumulated time in the 'G1 Young Generation' collector since process start, in milliseconds. Name is built at run time from the collector bean name. Part of `jvm_metrics_gc_time_millis`. | rate() per node. Divide by rate of the matching gc_count for mean time per collection. | reviewed | JvmMetrics.java:216-222 |
| `jvm_metrics_mem_heap_committed_m` | gauge | other | - | Heap memory committed by the JVM, in MiB. | Plot as is, MiB. Do not rate(). | reviewed | JvmMetrics.java:164-165 |
| `jvm_metrics_mem_heap_max_m` | gauge | other | - | Maximum heap size from MemoryMXBean, in MiB. Value is -1 if the max is undefined. | Plot as is, MiB. Filter out -1 before computing used/max ratios. | reviewed | JvmMetrics.java:166 |
| `jvm_metrics_mem_heap_used_m` | gauge | other | - | Heap memory in use, in MiB (bytes / 1048576), read at publish time. | Plot as is (unit MiB, not MB bytes). avg/max across nodes. Compare with mem_heap_max_m. | reviewed | JvmMetrics.java:157-168 |
| `jvm_metrics_mem_max_m` | gauge | other | - | Runtime.maxMemory() in MiB: the most memory the JVM will try to use (normally the max heap). | Plot as is, MiB. | reviewed | JvmMetrics.java:167 |
| `jvm_metrics_mem_non_heap_committed_m` | gauge | other | - | Non-heap memory (metaspace, code cache, etc.) committed by the JVM, in MiB. | Plot as is, MiB. | reviewed | JvmMetrics.java:162 |
| `jvm_metrics_mem_non_heap_max_m` | gauge | other | - | Maximum non-heap memory in MiB. Value is -1 when the JVM reports it as undefined (common). | Plot as is, MiB. Ignore -1 values; do not use as a ratio denominator. | reviewed | JvmMetrics.java:163 |
| `jvm_metrics_mem_non_heap_used_m` | gauge | other | - | Non-heap memory (metaspace, code cache, etc.) in use, in MiB. | Plot as is, MiB. | reviewed | JvmMetrics.java:161 |
| `jvm_metrics_threads_blocked` | gauge | count | - | Number of JVM threads currently in state BLOCKED, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). A rising blocked count suggests lock contention. | reviewed | JvmMetrics.java:231-289 |
| `jvm_metrics_threads_new` | gauge | count | - | Number of JVM threads currently in state NEW, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). | reviewed | JvmMetrics.java:231-289 |
| `jvm_metrics_threads_runnable` | gauge | count | - | Number of JVM threads currently in state RUNNABLE, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). | reviewed | JvmMetrics.java:231-289 |
| `jvm_metrics_threads_terminated` | gauge | count | - | Number of JVM threads currently in state TERMINATED, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). | reviewed | JvmMetrics.java:231-289 |
| `jvm_metrics_threads_timed_waiting` | gauge | count | - | Number of JVM threads currently in state TIMED_WAITING, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). | reviewed | JvmMetrics.java:231-289 |
| `jvm_metrics_threads_waiting` | gauge | count | - | Number of JVM threads currently in state WAITING, counted at publish time. Uses ThreadMXBean when enabled, else the current thread group only. | Plot as is per node; stack the states for a thread breakdown. Do not rate(). | reviewed | JvmMetrics.java:231-289 |

# Examples

* OM heap used per OM (unit `mbytes`)

```promql
max by (instance) (jvm_metrics_mem_heap_used_m{component="om"})
```

* Heap used percent of max, per DataNode (unit `percentunit`)

```promql
jvm_metrics_mem_heap_used_m{component="datanode"} / (jvm_metrics_mem_heap_max_m{component="datanode"} > 0)
```

* GC time as a fraction of wall time, per instance (unit `percentunit`)

```promql
sum by (instance) (rate(jvm_metrics_gc_time_millis[1m])) / 1000
```

* Mean GC pause per collection, SCM (unit `ms`)

```promql
sum by (instance) (rate(jvm_metrics_gc_time_millis{component="scm"}[5m])) / sum by (instance) (rate(jvm_metrics_gc_count{component="scm"}[5m]))
```

# See also
* [Netty direct memory](netty_metrics.md) - related group
* [HTTP server thread pool](http_server2.md) - related group
* [Hadoop metrics system health](metrics_system.md) - related group
* [JVM heap, GC and threads per service](../topics/jvm-gc.md) - topic
* [S3 Gateway request rate, errors and latency](../topics/s3-gateway-requests.md) - topic

# Sources

* [JvmMetrics.java](https://github.com/apache/hadoop/blob/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/source/JvmMetrics.java)
* [CpuMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/CpuMetrics.java)
