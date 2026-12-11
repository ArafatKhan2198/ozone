---
type: Ozone Metric Group
title: EC container reconstruction
description: DataNode counters of erasure-coded container and block group reconstructions that succeeded or failed, reported by the DataNode acting as reconstruction coordinator.
tags:
- datanode
- erasure-coding
- reconstruction
- replication
x-ozone-group: ec_reconstruction
x-ozone-services:
- datanode
x-ozone-prefixes:
- ec_reconstruction_metrics_
x-ozone-aliases:
- EC reconstruction
- erasure coding
- rebuild missing replica
- EC repair
- reconstruct container
- block group
- EC recovery
- reconstruction failure
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-prefer:
- For the number of replication and reconstruction tasks queued or running on a DataNode use replication_supervisor; for SCM-side EC health and commands use replication_manager.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ECReconstructionCoordinator
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ec/reconstruction/ECReconstructionCoordinator.java
  title: ECReconstructionCoordinator.java
- id: ECReconstructionMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ec/reconstruction/ECReconstructionMetrics.java
  title: ECReconstructionMetrics.java
---

# Overview

ECReconstructionMetrics is updated by ECReconstructionCoordinator on the DataNode that coordinates an EC reconstruction command. Container counters (reconstruction_total, reconstruction_fails_total) count one per container. The block group counters add the number of block groups of that container on each success or failure. Only the coordinator DataNode reports, so values are zero on DataNodes that never coordinated.

# Use for
* EC reconstructions completed and failed over time
* Block groups rebuilt after a datanode or disk loss
* Alert on failed EC reconstruction

# Watch out
* Prefer: For the number of replication and reconstruction tasks queued or running on a DataNode use replication_supervisor; for SCM-side EC health and commands use replication_manager.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ec_reconstruction_metrics_block_group_reconstruction_fails_total` | counter | count | - | Counter: block groups in containers whose EC reconstruction failed. Adds the block group count of the container on each failure. | increase() over the window; sum across datanodes. | reviewed | ECReconstructionMetrics.java:39 |
| `ec_reconstruction_metrics_block_group_reconstruction_total` | counter | count | - | Counter: block groups reconstructed successfully. Adds the number of block groups in the container on each successful container reconstruction. | increase()/rate(); sum across datanodes. | reviewed | ECReconstructionMetrics.java:38 |
| `ec_reconstruction_metrics_reconstruction_fails_total` | counter | count | - | Counter: EC container reconstructions that failed with an exception on this datanode (the coordinator). | increase() over the window; alert on > 0. | reviewed | ECReconstructionMetrics.java:41 |
| `ec_reconstruction_metrics_reconstruction_total` | counter | count | - | Counter: EC container reconstructions completed successfully on this datanode (the coordinator). | increase()/rate(); sum across datanodes. | reviewed | ECReconstructionMetrics.java:40 |

# Examples

* EC reconstructions completed per window (unit `short`)

```promql
sum(increase(ec_reconstruction_metrics_reconstruction_total[10m]))
```

* Failed EC reconstructions per DataNode (unit `short`)

```promql
sum by (instance) (increase(ec_reconstruction_metrics_reconstruction_fails_total[10m]))
```

* Block groups reconstructed per second (unit `ops`)

```promql
sum(rate(ec_reconstruction_metrics_block_group_reconstruction_total[5m]))
```

# See also
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [Replication Manager health](replication_manager.md) - related group
* [DataNode container replication tasks](measured_replicator.md) - related group
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [ECReconstructionCoordinator.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ec/reconstruction/ECReconstructionCoordinator.java)
* [ECReconstructionMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ec/reconstruction/ECReconstructionMetrics.java)
