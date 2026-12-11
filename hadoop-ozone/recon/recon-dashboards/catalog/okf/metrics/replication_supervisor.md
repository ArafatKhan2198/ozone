---
type: Ozone Metric Group
title: DataNode replication supervisor
description: DataNode queue and outcome counts of replication and reconstruction tasks (queued, in flight, success, failure, skipped, timeout), reported by each DataNode.
tags:
- datanode
- replication
- queue
- reconstruction
x-ozone-group: replication_supervisor
x-ozone-services:
- datanode
x-ozone-prefixes:
- replication_supervisor_metrics_
x-ozone-aliases:
- replication queue
- replication supervisor
- in-flight replication
- replication backlog
- replication streams
- replication timeout
- skipped replication
- replication tasks
- reconstruction tasks
- replication slots
x-ozone-metrics: 8
x-ozone-review:
  reviewed: 8
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: num_queued_replications as tasks waiting only
  why: it includes tasks currently running
  instead: compare with max_replication_streams for saturation
- term: num_requested_replications as submitted tasks
  why: it is counted when a task starts running
  instead: num_queued_replications for backlog
x-ozone-prefer:
- For bytes transferred and per-task duration use measured_replicator; for SCM-side replication commands and under-replicated counts use replication_manager.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ReplicationSupervisorMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/replication/ReplicationSupervisorMetrics.java
  title: ReplicationSupervisorMetrics.java
---

# Overview

ReplicationSupervisorMetrics reads ReplicationSupervisor on each DataNode when metrics are snapshotted. num_queued_replications counts tasks queued or running (decremented when a task finishes, so not only those waiting). num_in_flight_replications counts pending low and normal priority tasks. max_replication_streams is the pool size of the global executor and is not total capacity when per-volume push pools are enabled. The num_requested, success, failure, skipped and timeout values are declared as gauges but hold running totals that only grow and reset on DataNode restart. num_requested_replications counts tasks when they start running, not when submitted.

# Use for
* Replication and reconstruction backlog per DataNode
* Replication success, failure, skip and timeout rates
* Replication pool size versus queued tasks

# Watch out
* Not: num_queued_replications as tasks waiting only. Why: it includes tasks currently running. Instead: compare with max_replication_streams for saturation.
* Not: num_requested_replications as submitted tasks. Why: it is counted when a task starts running. Instead: num_queued_replications for backlog.
* Prefer: For bytes transferred and per-task duration use measured_replicator; for SCM-side replication commands and under-replicated counts use replication_manager.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `replication_supervisor_metrics_max_replication_streams` | gauge | count | - | Maximum pool size of the datanode's global replication handler executor. Not total capacity when per-volume push replication pools are enabled. | Plot as is per datanode; avg or max across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_failure_replications` | gauge | count | - | Number of failed replication and reconstruction tasks on this datanode, read from the supervisor at snapshot time. | Exposed as a gauge but holds a cumulative count that only grows (resets on datanode restart). Use rate()/increase() on it; sum across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_in_flight_replications` | gauge | count | - | Replication and reconstruction tasks currently pending on this datanode (low and normal priority). | Plot as is per datanode; avg or max across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_queued_replications` | gauge | count | - | Replication tasks queued or currently running on this datanode: incremented on enqueue and decremented only when the task finishes (or is rejected). Not just the waiting ones. | Plot as is per datanode; avg or max across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_requested_replications` | gauge | count | - | Replication tasks that started running on this datanode since start. Counted when the task begins to run, not when it is submitted; tasks ignored for an old SCM term count here but in no other outcome counter. | Exposed as a gauge but holds a cumulative count that only grows (resets on datanode restart). Use rate()/increase() on it; sum across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_skipped_replications` | gauge | count | - | Replication requests skipped because the container is already present. | Exposed as a gauge but holds a cumulative count that only grows (resets on datanode restart). Use rate()/increase() on it; sum across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_success_replications` | gauge | count | - | Replication tasks completed successfully. | Exposed as a gauge but holds a cumulative count that only grows (resets on datanode restart). Use rate()/increase() on it; sum across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |
| `replication_supervisor_metrics_num_timeout_replications` | gauge | count | - | Replication requests that timed out before being processed. | Exposed as a gauge but holds a cumulative count that only grows (resets on datanode restart). Use rate()/increase() on it; sum across datanodes. | reviewed | ReplicationSupervisorMetrics.java:55 |

# Examples

* Queued replication tasks per DataNode (unit `short`)

```promql
max by (instance) (replication_supervisor_metrics_num_queued_replications)
```

* Successful replication tasks per second (unit `ops`)

```promql
sum(rate(replication_supervisor_metrics_num_success_replications[5m]))
```

* Failed replication tasks per window (unit `short`)

```promql
sum by (instance) (increase(replication_supervisor_metrics_num_failure_replications[10m]))
```

* Queued tasks relative to pool size (unit `short`)

```promql
max by (instance) (replication_supervisor_metrics_num_queued_replications) / max by (instance) (replication_supervisor_metrics_max_replication_streams)
```

# See also
* [DataNode container replication tasks](measured_replicator.md) - related group
* [Replication Manager health](replication_manager.md) - related group
* [EC container reconstruction](ec_reconstruction.md) - related group
* [DataNode SCM command handlers](command_handler.md) - related group
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [ReplicationSupervisorMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/replication/ReplicationSupervisorMetrics.java)
