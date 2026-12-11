---
type: Ozone Metric Group
title: SCM container state and reports
description: Container counts by lifecycle state, container report processing, create and delete counts and placement choices, reported by SCM, plus its container location protocol (client and admin calls).
tags:
- scm
- container
- report
- placement
- protocol
x-ozone-group: scm_container
x-ozone-services:
- recon
- scm
x-ozone-prefixes:
- scm_container_manager_
- scm_container_metrics_
- scm_container_placement_
x-ozone-aliases:
- open containers
- closed containers
- quasi closed
- closing containers
- deleting containers
- container report
- ICR
- incremental container report
- container allocation
- container placement
- rack aware placement
- ScmContainerLocationProtocol
x-ozone-metrics: 23
x-ozone-review:
  reviewed: 23
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum container state gauges across SCMs
  why: each SCM reports the same cluster view
  instead: max, or one instance
- term: scm_container_location_protocol_time as latency
  why: it is a sum of milliseconds per type
  instead: rate(time) / rate(counter) by type
- term: scm_container_location_protocol_concurrency with rate()
  why: it goes up and down, it is a gauge
  instead: plot it as is or max_over_time
x-ozone-prefer:
- For OM to SCM block allocation and deletion RPCs use scm_block; for datanode to SCM RPCs use scm_datanode.
- For per-datanode container IO use storage_container; this group is the SCM view.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerManagerImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/ContainerManagerImpl.java
  title: ContainerManagerImpl.java
- id: SCMContainerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMContainerMetrics.java
  title: SCMContainerMetrics.java
- id: SCMContainerPlacementMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementMetrics.java
  title: SCMContainerPlacementMetrics.java
- id: SCMClientProtocolServer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMClientProtocolServer.java
  title: SCMClientProtocolServer.java
- id: SCMContainerPlacementRackAware
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementRackAware.java
  title: SCMContainerPlacementRackAware.java
- id: ProtocolMessageMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java
  title: ProtocolMessageMetrics.java
- id: SCMContainerPlacementRandom
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementRandom.java
  title: SCMContainerPlacementRandom.java
---

# Overview

SCMContainerMetrics gauges give the current number of containers per lifecycle state (open, closing, quasi closed, closed,
deleting, deleted) and the total, read from the SCM container state counts at each snapshot. SCMContainerManagerMetrics
counts container creates and deletes, list calls, and full and incremental container reports processed or failed.
SCMContainerPlacementMetrics counts datanode selection attempts, successes and fallbacks of the placement policies.
The scm_container_location_protocol_* series come from ProtocolMessageMetrics of the container location RPC server
(client and admin calls), one series per message type in the type label.

# Use for
* Containers per lifecycle state over time
* Container report and ICR processing rate and failures
* Container create and delete failures
* Placement fallback share and failed datanode selections
* Container location RPC rate and mean latency by request type

# Watch out
* Not: sum container state gauges across SCMs. Why: each SCM reports the same cluster view. Instead: max, or one instance.
* Not: scm_container_location_protocol_time as latency. Why: it is a sum of milliseconds per type. Instead: rate(time) / rate(counter) by type.
* Not: scm_container_location_protocol_concurrency with rate(). Why: it goes up and down, it is a gauge. Instead: plot it as is or max_over_time.
* Prefer: For OM to SCM block allocation and deletion RPCs use scm_block; for datanode to SCM RPCs use scm_datanode.
* Prefer: For per-datanode container IO use storage_container; this group is the SCM view.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_container_location_protocol_concurrency` | gauge | count | - | Number of ScmContainerLocationProtocol requests being processed right now on this SCM. Incremented when a request starts and decremented when it ends. It is exposed as a counter type but it goes up and down, so it is a gauge. | Plot as is, or max across SCMs. Do not rate() it. | reviewed | ProtocolMessageMetrics.java:47 |
| `scm_container_location_protocol_counter` | counter | ops | - | Total requests handled by the SCM container location protocol (client and admin calls such as allocate, list, close container), per request type. The type is a label. | rate() or increase(), grouped by the type label. Sum across SCMs. | reviewed | ProtocolMessageMetrics.java:86 |
| `scm_container_location_protocol_time` | counter | ms | - | Sum of the durations of requests of each type in the SCM container location protocol, measured with Time.monotonicNow, so in milliseconds. The type is a label. | rate(time)/rate(counter) by type gives mean latency in ms. Do not use the raw value. | reviewed | ProtocolMessageMetrics.java:86 |
| `scm_container_manager_metrics_num_container_reports_processed_failed` | counter | count | - | Number of full container reports from datanodes that SCM failed to process. Resets at SCM restart. | rate() or increase(). Sum across SCMs. | reviewed | ContainerManagerImpl.java:418 |
| `scm_container_manager_metrics_num_container_reports_processed_successful` | counter | count | - | Number of full container reports from datanodes that SCM processed successfully. | rate() or increase(). Compare with the failed series for an error ratio. | reviewed | ContainerManagerImpl.java:416 |
| `scm_container_manager_metrics_num_failure_create_containers` | counter | count | - | Number of container allocations that failed because no pipeline could be created or opened. Only this failure path increments it. | increase() over a window; alert on any increase. | reviewed | ContainerManagerImpl.java:201 |
| `scm_container_manager_metrics_num_failure_delete_containers` | counter | count | - | Number of container delete requests for a container ID that SCM does not know. | increase() over a window. | reviewed | ContainerManagerImpl.java:448 |
| `scm_container_manager_metrics_num_icr_reports_processed_failed` | counter | count | - | Number of incremental container reports (ICR) from datanodes that SCM failed to process. | rate() or increase(). | reviewed | ContainerManagerImpl.java:424 |
| `scm_container_manager_metrics_num_icr_reports_processed_successful` | counter | count | - | Number of incremental container reports (ICR) from datanodes that SCM processed successfully. | rate() or increase(). | reviewed | ContainerManagerImpl.java:422 |
| `scm_container_manager_metrics_num_list_container_ops` | counter | ops | - | Number of container list calls on the SCM container manager (all four listContainer variants). | rate() or increase(). | reviewed | ContainerManagerImpl.java:139-160 |
| `scm_container_manager_metrics_num_successful_create_containers` | counter | count | - | Number of containers SCM created successfully. | rate() or increase(). | reviewed | ContainerManagerImpl.java:270 |
| `scm_container_manager_metrics_num_successful_delete_containers` | counter | count | - | Number of containers removed from SCM container state successfully. | rate() or increase(). | reviewed | ContainerManagerImpl.java:446 |
| `scm_container_metrics_closed_containers` | gauge | count | - | Current number of containers in closed state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_closing_containers` | gauge | count | - | Current number of containers in closing state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_deleted_containers` | gauge | count | - | Current number of containers in deleted state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_deleting_containers` | gauge | count | - | Current number of containers in deleting state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_open_containers` | gauge | count | - | Current number of containers in open state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_quasi_closed_containers` | gauge | count | - | Current number of containers in quasi closed state, from the SCM container state counts, read at each metrics snapshot. Part of `scm_container_metrics_total_containers`. | Plot as is; each SCM reports the same cluster view, so use max or one SCM, not sum. | reviewed | SCMContainerMetrics.java:65-90 |
| `scm_container_metrics_total_containers` | gauge | count | - | Current number of containers in all lifecycle states, the sum of the per-state counts, at snapshot time. | Plot as is; use max across SCMs, not sum. | reviewed | SCMContainerMetrics.java:55-62 |
| `scm_container_placement_metrics_datanode_choose_attempt_count` | counter | count | - | Number of datanode selection attempts, including successful, fallback and failed ones. | rate() or increase(); success/attempt gives a hit ratio. | reviewed | SCMContainerPlacementMetrics.java:46 |
| `scm_container_placement_metrics_datanode_choose_fallback_count` | counter | count | - | Number of datanodes chosen after a placement constraint (such as rack) was relaxed. Rack-aware placement increments it only inside the success branch. Part of `scm_container_placement_metrics_datanode_choose_success_count`. | rate() or increase(); divide by success for the fallback share. | reviewed | SCMContainerPlacementMetrics.java:50 |
| `scm_container_placement_metrics_datanode_choose_success_count` | counter | count | - | Number of datanodes selected successfully by placement. | rate() or increase(). | reviewed | SCMContainerPlacementMetrics.java:48 |
| `scm_container_placement_metrics_datanode_request_count` | counter | count | - | Total datanodes requested from the container placement policies. Adds the number of nodes required on each placement request. | rate() or increase(). | reviewed | SCMContainerPlacementMetrics.java:44 |

# Examples

* Containers by state (unit `short`)

```promql
max by (__name__) ({__name__=~"scm_container_metrics_(open|closing|quasi_closed|closed|deleting|deleted)_containers"})
```

* Container reports processed per second (unit `ops`)

```promql
sum(rate(scm_container_manager_metrics_num_container_reports_processed_successful{component="scm"}[1m]))
```

* Container location RPC per second by type (unit `ops`)

```promql
sum by (type) (rate(scm_container_location_protocol_counter[1m]))
```

* Container location mean latency by type (unit `ms`)

```promql
sum by (type) (rate(scm_container_location_protocol_time[5m])) / sum by (type) (rate(scm_container_location_protocol_counter[5m]))
```

# See also
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM pipeline lifecycle](scm_pipeline.md) - related group
* [SCM block deletion and block RPC](scm_block.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [Recon SCM container sync](recon_scm.md) - related group
* [SCM and Recon event queue backlog](../topics/event-queues.md) - topic
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic
* [SCM safe mode](../topics/scm-safe-mode.md) - topic

# Sources

* [ContainerManagerImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/ContainerManagerImpl.java)
* [SCMContainerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMContainerMetrics.java)
* [SCMContainerPlacementMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementMetrics.java)
* [SCMClientProtocolServer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMClientProtocolServer.java)
* [SCMContainerPlacementRackAware.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementRackAware.java)
* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
* [SCMContainerPlacementRandom.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/algorithms/SCMContainerPlacementRandom.java)
