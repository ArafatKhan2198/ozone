---
type: Ozone Monitoring Topic
title: JVM heap, GC and threads per service
description: GC pause pressure, heap and non-heap memory, thread states and CPU load of each Ozone JVM (OM, SCM, DataNode, S3 Gateway, Recon), chosen by the component label.
tags:
- jvm
- gc
- heap
- threads
- memory
x-ozone-aliases:
- GC
- GC pause
- garbage collection
- heap
- out of memory
- OOM
- memory leak
- threads
- blocked threads
- JVM
- CPU load
x-ozone-groups:
  primary:
  - jvm_metrics
  secondary:
  - metrics_system
  - component_version
  - ozone_build
x-ozone-not:
- term: jvm_metrics_mem_* with unit bytes
  why: the values are MiB
  instead: unit MiB (mbytes) or multiply by 1048576
- term: heap used / jvm_metrics_mem_heap_max_m without a filter
  why: max is -1 when undefined
  instead: divide by (max > 0)
- term: sum of jvm_metrics_* across components
  why: every service reports the same names
  instead: filter or group by component and instance
- term: jvm_metrics_cpu_* negative values
  why: negative means the load is not available
  instead: filter >= 0
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* GC time and GC pause per service (is GC the cause of slowness)
* Heap used versus max per service, growth over time (leak, OOM risk)
* Non-heap and metaspace growth
* Thread counts by state, blocked threads
* JVM and host CPU load per node
* Which Ozone versions run, and is each node finalized

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Share of time in GC | `jvm_metrics_gc_time_millis` (ms counter) | [JVM memory, GC, threads, CPU](../metrics/jvm_metrics.md) | `sum by (instance) (rate(...[1m])) / 1000` |
| GC runs per second | `jvm_metrics_gc_count` | same | `rate()` per instance |
| Mean pause | `jvm_metrics_gc_time_millis` over `jvm_metrics_gc_count` | same | ratio of rates, ms |
| Per collector | `jvm_metrics_gc_count_g1_young_generation`, `_g1_old_generation`, `jvm_metrics_gc_time_millis_g1_*` | same | `increase()`; exist only for collectors in use |
| Heap | `jvm_metrics_mem_heap_used_m`, `_heap_max_m`, `_heap_committed_m` (MiB) | same | gauges |
| Non-heap | `jvm_metrics_mem_non_heap_used_m` | same | gauge |
| Threads | `jvm_metrics_threads_blocked`, `_runnable`, `_waiting`, `_timed_waiting` | same | gauges per instance |
| CPU | `jvm_metrics_cpu_jvm_load`, `_cpu_system_load` (0 to 1) | same | gauge, filter >= 0 |
| Metrics pipeline health | `metrics_system_dropped_pub_all`, `metrics_system_sink_prometheus_qsize` | [Hadoop metrics system](../metrics/metrics_system.md) | `increase()`; gauge |
| Running version | `ozone_build_info` (value always 1) | [Ozone build info](../metrics/ozone_build.md) | `count by (component, version)` |
| Finalization | `component_version_manager_metrics_software_version`, `_apparent_version` | [Component version](../metrics/component_version.md) | difference 0 = finalized |

# Panels to build
* GC time share per instance (percentunit); mean GC pause per instance (ms).
* Heap used per instance (MiB) and heap percent of max; non-heap used.
* Blocked and runnable threads; CPU load per node (percentunit).
* Table of versions (`ozone_build_info`).

# Examples
* GC time as a fraction of wall time, per JVM instance
```promql
sum by (instance) (rate(jvm_metrics_gc_time_millis[1m])) / 1000
```
* Mean GC pause per collection, SCM (ms)
```promql
sum by (instance) (rate(jvm_metrics_gc_time_millis{component="scm"}[5m])) / sum by (instance) (rate(jvm_metrics_gc_count{component="scm"}[5m]))
```
* Heap used percent of max, DataNode
```promql
jvm_metrics_mem_heap_used_m{component="datanode"} / (jvm_metrics_mem_heap_max_m{component="datanode"} > 0)
```
* Old generation collections in one hour
```promql
sum by (instance) (increase(jvm_metrics_gc_count_g1_old_generation[1h]))
```
* Blocked threads per instance
```promql
max by (instance) (jvm_metrics_threads_blocked)
```
* Dropped metrics publishes in one hour
```promql
sum by (component) (increase(metrics_system_dropped_pub_all[1h]))
```
* Instances per version
```promql
count by (component, version) (ozone_build_info)
```

# Watch out
* Memory values are MiB, not bytes. GC counters are ms and counts since process start: use `rate()`.
* GC mean pause is NaN when no collection ran in the window; a small GC share on an idle cluster is normal.
* `jvm_metrics_gc_*_<collector>` names are built from the running collector, so they exist only for it.
* `ozone_build_info` and the version gauges are identities, not quantities: never sum or average them.
* Off-heap Netty memory is a separate group (`netty_metrics`).

# See also
* [JVM memory, GC, threads, CPU](../metrics/jvm_metrics.md) - all JVM metrics
* [Hadoop metrics system](../metrics/metrics_system.md) - missing or stale metrics
* [Netty direct memory](../metrics/netty_metrics.md) - off-heap memory
