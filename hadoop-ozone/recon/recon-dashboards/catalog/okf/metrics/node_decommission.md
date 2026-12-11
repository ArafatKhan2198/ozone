---
type: Ozone Metric Group
title: Datanode decommission progress
description: 'Progress of datanode decommission and maintenance as seen by the SCM DatanodeAdminMonitor: tracked nodes, pipelines waiting to close and container replication state on those nodes.'
tags:
- scm
- decommission
- maintenance
- datanode
- leader
x-ozone-group: node_decommission
x-ozone-services:
- scm
x-ozone-prefixes:
- node_decommission_metrics_
x-ozone-aliases:
- decommission
- decommissioning
- decommission progress
- decommission stuck
- recommission
- datanode admin
- node drain
- take node offline
- pipelines waiting to close
- ozone admin datanode decommission
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 6
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: container totals as distinct containers
  why: a container on several tracked nodes is counted once per node
  instead: read them as work per node, not unique containers
- term: sum across SCMs
  why: values come from the leader SCM monitor
  instead: use max across SCMs
x-ozone-prefer:
- For the replication commands sent for the drain use replication_manager.
- For node state counts (in service, decommissioning, dead) use scm_node.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: NodeDecommissionMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/NodeDecommissionMetrics.java
  title: NodeDecommissionMetrics.java
---

# Overview

NodeDecommissionMetrics is updated by DatanodeAdminMonitorImpl on the leader SCM on each monitor cycle. It counts datanodes tracked for decommission or maintenance, tracked for recommission, open pipelines still waiting to close, and, summed per tracked node, containers that are sufficiently replicated, under-replicated or not yet closed. The container and pipeline values are rebuilt each cycle; a container held by several tracked nodes is counted once per node, and the replication counts only include nodes whose pipelines have closed.

# Use for
* How many datanodes are decommissioning or in maintenance
* Is a decommission stuck waiting for pipelines to close
* Containers still to be replicated before nodes can go offline
* Decommission progress as sufficiently replicated versus under-replicated containers

# Watch out
* Not: container totals as distinct containers. Why: a container on several tracked nodes is counted once per node. Instead: read them as work per node, not unique containers.
* Not: sum across SCMs. Why: values come from the leader SCM monitor. Instead: use max across SCMs.
* Prefer: For the replication commands sent for the drain use replication_manager.
* Prefer: For node state counts (in service, decommissioning, dead) use scm_node.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `node_decommission_metrics_containers_sufficiently_replicated_total` | gauge | count | - | Containers on tracked nodes that are sufficiently replicated, summed per tracked node (a container on several tracked nodes counts once per node). Rebuilt each DatanodeAdminMonitor cycle; only counted for nodes whose pipelines have closed. | Plot as is from the leader SCM; use max across SCMs rather than sum. | reviewed | NodeDecommissionMetrics.java:55 |
| `node_decommission_metrics_containers_un_closed_total` | gauge | count | - | Containers on tracked nodes whose replica set is not healthy enough for the node to go offline (isHealthyEnoughForOffline false; usually not yet closed), summed per tracked node. Rebuilt each monitor cycle; DELETING/DELETED containers are excluded. | Plot as is from the leader SCM; use max across SCMs rather than sum. | reviewed | NodeDecommissionMetrics.java:52 |
| `node_decommission_metrics_containers_under_replicated_total` | gauge | count | - | Containers on tracked nodes that ReplicationManager reports under replicated, summed per tracked node. Rebuilt each monitor cycle; only counted for nodes whose pipelines have closed. Summed over tracked nodes, so a container held by several tracked nodes is counted once per node. | Plot as is from the leader SCM; use max across SCMs rather than sum. | reviewed | NodeDecommissionMetrics.java:49 |
| `node_decommission_metrics_decommissioning_maintenance_nodes_total` | gauge | count | - | Number of datanodes tracked in decommissioning or maintenance. Set by SCM from the DatanodeAdminMonitor (setter on each monitor cycle); only nodes tracked in decommission or maintenance are counted. | Plot as is from the leader SCM; use max across SCMs. | reviewed | NodeDecommissionMetrics.java:46 |
| `node_decommission_metrics_pipelines_waiting_to_close_total` | gauge | count | - | Open pipelines of tracked nodes still waiting to close, summed per tracked node (a pipeline spanning several tracked nodes counts once per node). Rebuilt each monitor cycle. | Plot as is from the leader SCM; use max across SCMs. | reviewed | NodeDecommissionMetrics.java:50 |
| `node_decommission_metrics_recommission_nodes_total` | gauge | count | - | Number of datanodes tracked for recommissioning. Set by SCM from the DatanodeAdminMonitor (setter on each monitor cycle); only nodes tracked in decommission or maintenance are counted. | Plot as is from the leader SCM; use max across SCMs. | reviewed | NodeDecommissionMetrics.java:48 |

# Examples

* Datanodes decommissioning or in maintenance (use max across SCMs) (unit `short`)

```promql
max(node_decommission_metrics_decommissioning_maintenance_nodes_total)
```

* Pipelines waiting to close (use max across SCMs) (unit `short`)

```promql
max(node_decommission_metrics_pipelines_waiting_to_close_total)
```

* Under-replicated containers on tracked nodes (use max across SCMs) (unit `short`)

```promql
max(node_decommission_metrics_containers_under_replicated_total)
```

* Sufficiently replicated containers on tracked nodes (use max across SCMs) (unit `short`)

```promql
max(node_decommission_metrics_containers_sufficiently_replicated_total)
```

# See also
* [Replication Manager health](replication_manager.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM pipeline lifecycle](scm_pipeline.md) - related group
* [SCM datanode health and decommission](../topics/scm-node-health-decommission.md) - topic

# Sources

* [NodeDecommissionMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/NodeDecommissionMetrics.java)
