---
type: Ozone Metric Group
title: OM lock wait and hold time
description: How long OM threads wait for and hold the OzoneManagerLock read and write locks, reported by each OM, for finding lock contention behind slow requests.
tags:
- om
- lock
- contention
- latency
x-ozone-group: om_lock
x-ozone-services:
- om
- recon
x-ozone-prefixes:
- om_lock_metrics_
x-ozone-aliases:
- lock contention
- lock wait
- lock held
- write lock
- read lock
- OzoneManagerLock
- slow OM locking
- bucket lock
- volume lock
- lock waiting time
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: avg_time of a lock stat as exact latency
  why: samples are truncated to whole ms, so sub-millisecond waits count as 0
  instead: treat any avg_time above 0 as a contention signal
- term: rate() on avg_time
  why: it is the mean of the last interval and keeps its value while idle
  instead: plot as is per OM; weight by rate(num_ops) to combine
x-ozone-prefer:
- For request latency broken down by step use om_performance; this group only shows lock time.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OMLockMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/interface-storage/src/main/java/org/apache/hadoop/ozone/om/lock/OMLockMetrics.java
  title: OMLockMetrics.java
---

# Overview

OMLockMetrics is updated by OzoneManagerLock on the first (non-reentrant) acquisition and release of a read or write lock. Each of the four stats (read and write, waiting and held) is a ConcurrentMutableStat in milliseconds with num_ops and avg_time. The time is measured in nanoseconds and truncated to whole milliseconds, so fast locks record 0 and avg_time reads low. Every OM reports its own values; the Recon series of the same name stays at 0.

# Use for
* Write lock wait time per OM as a sign of contention
* How often locks are taken (lock acquisitions per second)
* Long lock hold times that block other requests

# Watch out
* Not: avg_time of a lock stat as exact latency. Why: samples are truncated to whole ms, so sub-millisecond waits count as 0. Instead: treat any avg_time above 0 as a contention signal.
* Not: rate() on avg_time. Why: it is the mean of the last interval and keeps its value while idle. Instead: plot as is per OM; weight by rate(num_ops) to combine.
* Prefer: For request latency broken down by step use om_performance; this group only shows lock time.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `om_lock_metrics_read_lock_held_time` | rate | ms | avg_time, num_ops | Milliseconds for the read lock held time per outermost (non-reentrant) acquisition in OzoneManagerLock. Computed in nanoseconds then truncated to whole ms, so sub-millisecond samples record as 0 and avg_time is biased low when locks are fast. ConcurrentMutableStat: num_ops is samples, avg_time mean of last interval. | num_ops: rate(). avg_time: plot as is per OM, never rate(); weight by rate(num_ops). | reviewed | OMLockMetrics.java:45 |
| `om_lock_metrics_read_lock_waiting_time` | rate | ms | avg_time, num_ops | Milliseconds for the read lock waiting time per outermost (non-reentrant) acquisition in OzoneManagerLock. Computed in nanoseconds then truncated to whole ms, so sub-millisecond samples record as 0 and avg_time is biased low when locks are fast. ConcurrentMutableStat: num_ops is samples, avg_time mean of last interval. | num_ops: rate(). avg_time: plot as is per OM, never rate(); weight by rate(num_ops). | reviewed | OMLockMetrics.java:45 |
| `om_lock_metrics_write_lock_held_time` | rate | ms | avg_time, num_ops | Milliseconds for the write lock held time per outermost (non-reentrant) acquisition in OzoneManagerLock. Computed in nanoseconds then truncated to whole ms, so sub-millisecond samples record as 0 and avg_time is biased low when locks are fast. ConcurrentMutableStat: num_ops is samples, avg_time mean of last interval. | num_ops: rate(). avg_time: plot as is per OM, never rate(); weight by rate(num_ops). | reviewed | OMLockMetrics.java:45 |
| `om_lock_metrics_write_lock_waiting_time` | rate | ms | avg_time, num_ops | Milliseconds for the write lock waiting time per outermost (non-reentrant) acquisition in OzoneManagerLock. Computed in nanoseconds then truncated to whole ms, so sub-millisecond samples record as 0 and avg_time is biased low when locks are fast. ConcurrentMutableStat: num_ops is samples, avg_time mean of last interval. | num_ops: rate(). avg_time: plot as is per OM, never rate(); weight by rate(num_ops). | reviewed | OMLockMetrics.java:45 |

# Examples

* Write lock acquisitions per second per OM (unit `ops`)

```promql
sum by (instance) (rate(om_lock_metrics_write_lock_waiting_time_num_ops{component="om"}[1m]))
```

* Write lock waiting time per OM (unit `ms`)

```promql
max by (instance) (om_lock_metrics_write_lock_waiting_time_avg_time{component="om"})
```

* Write lock held time per OM (unit `ms`)

```promql
max by (instance) (om_lock_metrics_write_lock_held_time_avg_time{component="om"})
```

* Read lock waiting time per OM (unit `ms`)

```promql
max by (instance) (om_lock_metrics_read_lock_waiting_time_avg_time{component="om"})
```

# See also
* [OM request latency breakdown](om_performance.md) - related group
* [OM request counters](om_metrics.md) - related group
* [OM locks and caches](../topics/om-locks-caches.md) - topic

# Sources

* [OMLockMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/interface-storage/src/main/java/org/apache/hadoop/ozone/om/lock/OMLockMetrics.java)
