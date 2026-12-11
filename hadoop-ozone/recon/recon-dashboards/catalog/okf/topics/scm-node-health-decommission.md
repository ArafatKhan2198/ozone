---
type: Ozone Monitoring Topic
title: SCM datanode health and decommission
description: Healthy, stale and dead datanodes, non-writable nodes, and decommission or maintenance progress as seen by SCM; Recon reports the same node values.
tags:
- scm
- datanode
- health
- decommission
- maintenance
x-ozone-aliases:
- datanode health
- dead node
- stale node
- healthy nodes
- decommission
- decommissioning
- maintenance mode
- recommission
- node down
- non-writable
- heartbeat
x-ozone-groups:
  primary:
  - scm_node
  - node_decommission
  secondary:
  - scm_datanode
  - event_queue
x-ozone-not:
- term: sum of scm_node_manager_* across SCMs or SCM plus Recon
  why: SCM and Recon report the same node values
  instead: max(...) or one instance
- term: sum across SCMs of node_decommission_metrics_*
  why: values come from the leader SCM monitor
  instead: max across SCMs
- term: node_decommission_metrics_containers_* as distinct containers
  why: a container on several tracked nodes counts once per node
  instead: read as work per node
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many datanodes are healthy, stale or dead?
* Which datanodes are decommissioning or in maintenance, and how far along are they?
* Is a decommission stuck waiting for pipelines to close?
* How many datanodes cannot accept writes?
* Are datanode heartbeats arriving and being processed?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| In-service nodes by health | `scm_node_manager_in_service_healthy_nodes`, `_in_service_stale_nodes`, `_in_service_dead_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max(...)` per metric |
| Decommission and maintenance by health | `scm_node_manager_decommissioning_{healthy,stale,dead}_nodes`, `_decommissioned_*_nodes`, `_entering_maintenance_*_nodes`, `_in_maintenance_*_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max(...)` |
| All known nodes | `scm_node_manager_all_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max` |
| Nodes that cannot take writes, nodes with failed volumes | `scm_node_manager_non_writable_nodes`, `scm_node_manager_volume_failures` (datanodes with a failed volume) | [SCM datanode states and capacity](../metrics/scm_node.md) | `max` |
| Heartbeats | `scm_node_manager_num_hb_processed`, `_num_hb_processing_failed` | [SCM datanode states and capacity](../metrics/scm_node.md) | `rate()`; failed = unregistered node |
| Nodes being drained | `node_decommission_metrics_decommissioning_maintenance_nodes_total`, `_recommission_nodes_total` | [Datanode decommission progress](../metrics/node_decommission.md) | `max` |
| Drain progress | `node_decommission_metrics_pipelines_waiting_to_close_total`, `_containers_under_replicated_total`, `_containers_sufficiently_replicated_total`, `_containers_un_closed_total` | [Datanode decommission progress](../metrics/node_decommission.md) | `max` |
| Datanode RPC to SCM | `scm_datanode_protocol_counter` (by `type`) | [SCM datanode protocol RPC](../metrics/scm_datanode.md) | `sum by (type) (rate(...[1m]))` |
| Dead and stale node events | `event_queue_dead_node_for_dead_node_handler_done`, `event_queue_stale_node_for_stale_node_handler_done` | [SCM and Recon event queue](../metrics/event_queue.md) | `increase(...[1h])` by instance |

# Panels to build
* Node health (stat per state: healthy, stale, dead; `short`).
* Decommission and maintenance node counts (timeseries, `short`).
* Drain progress: pipelines waiting, under-replicated, sufficiently replicated (timeseries, `short`).
* Heartbeats per second (timeseries, `ops`).

# Examples
* Healthy, stale and dead in-service datanodes
```promql
max(scm_node_manager_in_service_healthy_nodes)
max(scm_node_manager_in_service_stale_nodes)
max(scm_node_manager_in_service_dead_nodes)
```
* Datanodes decommissioning, any health
```promql
max(scm_node_manager_decommissioning_healthy_nodes) + max(scm_node_manager_decommissioning_stale_nodes) + max(scm_node_manager_decommissioning_dead_nodes)
```
* Datanodes tracked for decommission or maintenance
```promql
max(node_decommission_metrics_decommissioning_maintenance_nodes_total)
```
* Pipelines waiting to close, under-replicated containers on tracked nodes
```promql
max(node_decommission_metrics_pipelines_waiting_to_close_total)
max(node_decommission_metrics_containers_under_replicated_total)
```
* Heartbeats processed per second per SCM
```promql
max by (instance) (rate(scm_node_manager_num_hb_processed[1m]))
```

# Watch out
* Node counts are the same on scm1, scm2, scm3 and Recon; use `max`, not `sum`.
* `node_decommission_metrics_*` are zero when no node is being drained; that is normal on an idle cluster.

# See also
* [SCM containers and Replication Manager](scm-containers-replication-manager.md) - replication work during a drain
* [SCM safe mode](scm-safe-mode.md) - registered datanodes at startup
