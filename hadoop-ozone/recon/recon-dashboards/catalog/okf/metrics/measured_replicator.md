---
type: Ozone Metric Group
title: DataNode container replication tasks
description: DataNode counters and cumulative time of push replication tasks (this DataNode sending a container to another), success and failure, bytes transferred and queue wait, reported by each DataNode.
tags:
- datanode
- replication
- throughput
- latency
x-ozone-group: measured_replicator
x-ozone-services:
- datanode
x-ozone-prefixes:
- measured_replicator_failure
- measured_replicator_failure_
- measured_replicator_queue_
x-ozone-aliases:
- replication throughput
- container copy
- closed container replication
- replicate container
- replication bytes
- replication failure
- queue wait
- push replication
- send container
x-ozone-metrics: 7
x-ozone-review:
  reviewed: 7
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on *_time or queue_time and reading it as a duration
  why: they are cumulative milliseconds
  instead: increase(time) / increase(count) for a mean in ms
x-ozone-prefer:
- For queued, in-flight and timed-out replication tasks on the same DataNode use replication_supervisor; for what SCM asks for use replication_manager.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: MeasuredReplicator
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/replication/MeasuredReplicator.java
  title: MeasuredReplicator.java
---

# Overview

MeasuredReplicator wraps the DataNode push replicator (the replicator used for ReplicateContainerCommand, which sends a container to a target DataNode) and updates its counters in replicate() for each task. success counts tasks that ended DONE and failure counts tasks that ended FAILED. SKIPPED tasks count in neither. The *_time and *_bytes values and queue_time are cumulative gauges, accumulated since start, so use increase() and divide by increase() of the matching count for a mean. queue_time is added for every task including SKIPPED, so a mean queue wait divided by success plus failure is slightly low-biased. The replicator name appears in the series labels.

# Use for
* Replication throughput in bytes per second per DataNode
* Replication tasks succeeded versus failed
* Average duration of a successful replication
* Average wait in the queue before replication starts

# Watch out
* Not: rate() on *_time or queue_time and reading it as a duration. Why: they are cumulative milliseconds. Instead: increase(time) / increase(count) for a mean in ms.
* Prefer: For queued, in-flight and timed-out replication tasks on the same DataNode use replication_supervisor; for what SCM asks for use replication_manager.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `measured_replicator_failure` | counter | count | - | Replication tasks that ended in FAILED status on this datanode (MeasuredReplicator.replicate:82). Datanode closed-container replication (the MeasuredReplicator instance is registered per replicator name, so the name appears in the Prometheus record/label). | rate() or increase(); sum across datanodes. | reviewed | MeasuredReplicator.java:44 |
| `measured_replicator_failure_bytes` | gauge | bytes | - | Bytes transferred by failed replication tasks, accumulated since start (incr by task transferred bytes). Declared as a gauge but only increases, so it behaves as a counter. | Use rate() or increase() since it is cumulative; sum across datanodes. | reviewed | MeasuredReplicator.java:55 |
| `measured_replicator_failure_time` | gauge | ms | - | Milliseconds spent on failed replication tasks, accumulated since start. Cumulative gauge. Divide increase() by increase() of measured_replicator_failure for mean time. | rate()/increase(); divide by increase(measured_replicator_failure) for average duration. | reviewed | MeasuredReplicator.java:87 |
| `measured_replicator_queue_time` | gauge | ms | - | Milliseconds tasks waited in the queue before replicate() started, accumulated over every task passed to replicate(), whatever its final status (including SKIPPED), since start. Cumulative gauge. | increase() divided by increase() of (success + failure) for an approximate mean queue wait; it is slightly low-biased in the divisor because tasks that end SKIPPED add queue time but no success or failure count. | reviewed | MeasuredReplicator.java:79 |
| `measured_replicator_success` | counter | count | - | Replication tasks that ended in DONE status on this datanode. Datanode closed-container replication (the MeasuredReplicator instance is registered per replicator name, so the name appears in the Prometheus record/label). | rate() or increase(); sum across datanodes. | reviewed | MeasuredReplicator.java:42 |
| `measured_replicator_success_time` | gauge | ms | - | Milliseconds spent on successful replication tasks, accumulated since start. Cumulative gauge. | increase() divided by increase(measured_replicator_success) for mean duration. | reviewed | MeasuredReplicator.java:96 |
| `measured_replicator_transferred_bytes` | gauge | bytes | - | Bytes transferred by successful replication tasks, accumulated since start. Cumulative gauge. | rate() gives replication throughput; sum across datanodes. | reviewed | MeasuredReplicator.java:92 |

# Examples

* Replication throughput per DataNode (unit `Bps`)

```promql
sum by (instance) (rate(measured_replicator_transferred_bytes[5m]))
```

* Failed replication tasks per window (unit `short`)

```promql
sum(increase(measured_replicator_failure[10m]))
```

* Average successful replication duration (unit `ms`)

```promql
sum(increase(measured_replicator_success_time[10m])) / sum(increase(measured_replicator_success[10m]))
```

# See also
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [Replication Manager health](replication_manager.md) - related group
* [EC container reconstruction](ec_reconstruction.md) - related group
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [MeasuredReplicator.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/replication/MeasuredReplicator.java)
