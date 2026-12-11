---
type: Ozone Metric Group
title: DataNode disk balancer
description: DataNode disk balancer progress, container moves between volumes of one DataNode (count, bytes, duration, failures) and idle loops, reported by each DataNode.
tags:
- datanode
- disk-balancer
- volume
- move
x-ozone-group: disk_balancer
x-ozone-services:
- datanode
x-ozone-prefixes:
- disk_balancer_service_
x-ozone-aliases:
- disk balancer
- intra-node balancing
- volume balancing
- move container between disks
- disk usage skew
- balancer bandwidth
- disk rebalance
- volume density
x-ozone-metrics: 8
x-ozone-review:
  reviewed: 8
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: disk balancer for moves between DataNodes
  why: this group moves containers between volumes of one DataNode only
  instead: container_balancer for cluster-wide balancing
x-ozone-prefer:
- For cluster-wide DataNode balancing use container_balancer; for per-volume used and available space use volume_info or datanode_storage.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: DiskBalancerService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/diskbalancer/DiskBalancerService.java
  title: DiskBalancerService.java
- id: DiskBalancerServiceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/diskbalancer/DiskBalancerServiceMetrics.java
  title: DiskBalancerServiceMetrics.java
---

# Overview

DiskBalancerServiceMetrics is updated by DiskBalancerService on each DataNode. It moves containers from the fullest to the emptiest volume of the same DataNode. running_loop_count counts every loop that ran (not paused or stopped), including idle ones. The two idle_loop_* counters are subsets of it: the bandwidth limit for the window was already used, or no source and destination volume pair was found (balanced, or nothing fits). move_success_time and move_failure_time are MutableRate stats in milliseconds, one sample per move.

# Use for
* Disk balancing throughput in bytes per second per DataNode
* Successful versus failed container moves
* Whether the balancer is throttled by bandwidth or has nothing left to move
* Average duration of a container move

# Watch out
* Not: disk balancer for moves between DataNodes. Why: this group moves containers between volumes of one DataNode only. Instead: container_balancer for cluster-wide balancing.
* Prefer: For cluster-wide DataNode balancing use container_balancer; for per-volume used and available space use volume_info or datanode_storage.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `disk_balancer_service_metrics_failure_count` | counter | count | - | Counter: disk balancer container moves that failed. | increase()/rate(); sum across datanodes. | reviewed | DiskBalancerServiceMetrics.java:45 |
| `disk_balancer_service_metrics_idle_loop_exceeds_bandwidth_count` | counter | count | - | Counter: balancer loops that did nothing because the bandwidth limit for the current window was already used. Part of `disk_balancer_service_metrics_running_loop_count`. | increase()/rate() per node. | reviewed | DiskBalancerServiceMetrics.java:60 |
| `disk_balancer_service_metrics_idle_loop_no_available_volume_pair_count` | counter | count | - | Counter: balancer loops that found no source/destination volume pair to move between (balanced or no fit). Part of `disk_balancer_service_metrics_running_loop_count`. | increase()/rate() per node. | reviewed | DiskBalancerServiceMetrics.java:57 |
| `disk_balancer_service_metrics_move_failure_time` | rate | ms | avg_time, num_ops | MutableRate of milliseconds spent on failed container moves (Time.monotonicNow difference), one sample per failed move. | num_ops: increase() for failed moves. avg_time is a gauge in ms; chart per node, never rate(). | reviewed | DiskBalancerServiceMetrics.java:51 |
| `disk_balancer_service_metrics_move_success_time` | rate | ms | avg_time, num_ops | MutableRate of milliseconds spent on successful container moves, one sample per successful move. | num_ops: increase() for successful moves. avg_time is a gauge in ms; chart per node, never rate(). | reviewed | DiskBalancerServiceMetrics.java:48 |
| `disk_balancer_service_metrics_running_loop_count` | counter | count | - | Counter: balancer loops that ran (not paused/stopped). Includes idle loops. | rate()/increase() per node. Idle ratio = (idle_loop_*) / running_loop_count. | reviewed | DiskBalancerServiceMetrics.java:54 |
| `disk_balancer_service_metrics_success_bytes` | counter | bytes | - | Counter: total container bytes moved by successful disk balancer moves. | rate() gives balancing throughput; increase() gives bytes moved. Sum across datanodes. | reviewed | DiskBalancerServiceMetrics.java:42 |
| `disk_balancer_service_metrics_success_count` | counter | count | - | Counter: successful disk balancer container moves. | increase()/rate(); sum across datanodes. | reviewed | DiskBalancerServiceMetrics.java:39 |

# Examples

* Disk balancing throughput per DataNode (unit `Bps`)

```promql
sum by (instance) (rate(disk_balancer_service_metrics_success_bytes[5m]))
```

* Successful container moves per window (unit `short`)

```promql
sum(increase(disk_balancer_service_metrics_success_count[10m]))
```

* Idle loops because of bandwidth limit, share of running loops (unit `percentunit`)

```promql
sum(rate(disk_balancer_service_metrics_idle_loop_exceeds_bandwidth_count[5m])) / sum(rate(disk_balancer_service_metrics_running_loop_count[5m]))
```

* Average move duration per DataNode (unit `ms`)

```promql
max by (instance) (disk_balancer_service_metrics_move_success_time_avg_time)
```

# See also
* [Container balancer progress](container_balancer.md) - related group
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode total Ozone storage](datanode_storage.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [DiskBalancerService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/diskbalancer/DiskBalancerService.java)
* [DiskBalancerServiceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/diskbalancer/DiskBalancerServiceMetrics.java)
