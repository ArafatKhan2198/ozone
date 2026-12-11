---
type: Ozone Monitoring Topic
title: SCM safe mode
description: Is SCM in safe mode, and which exit rules (datanodes, containers, pipelines) are satisfied; reported by SCM.
tags:
- scm
- safe-mode
- startup
- datanodes
- pipelines
x-ozone-aliases:
- safe mode
- safemode
- SCM stuck in safe mode
- SCM startup
- SCM restart
- exit safe mode
- registered datanodes
- cluster not ready
- read-only cluster
x-ozone-groups:
  primary:
  - safe_mode
  secondary:
  - scm_node
  - scm_pipeline
  - scm_container
  - event_queue
x-ozone-not:
- term: rate() on safe_mode_metrics_current_*_count
  why: they are progress values, not event rates
  instead: plot as is next to the matching *_threshold gauge
- term: safe_mode_metrics_scm_safe_mode_exit_duration_ms before the first exit
  why: it stays 0 until SCM has left safe mode once after this start
  instead: check safe_mode_metrics_scm_in_safe_mode first
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is SCM in safe mode right now, on which SCM?
* Which rule keeps SCM in safe mode: datanodes, containers or pipelines?
* How many datanodes have registered versus how many are required?
* How long did SCM stay in safe mode on the last start?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| In safe mode (1) or not (0) | `safe_mode_metrics_scm_in_safe_mode` | [SCM safe mode progress](../metrics/safe_mode.md) | `max by (instance)`, state timeline |
| Datanode rule | `safe_mode_metrics_current_registered_datanodes_count` vs `safe_mode_metrics_num_required_datanodes_threshold` | [SCM safe mode progress](../metrics/safe_mode.md) | as is, per SCM |
| Container rule (Ratis, EC) | `safe_mode_metrics_current_containers_with_one_replica_reported_count` vs `..._num_container_with_one_replica_reported_threshold`; EC: `..._containers_with_ec_data_replica_reported_count` vs `..._num_container_with_ec_data_replica_reported_threshold` | [SCM safe mode progress](../metrics/safe_mode.md) | as is |
| Pipeline rules | `safe_mode_metrics_current_healthy_pipelines_count` vs `..._num_healthy_pipelines_threshold`; `..._current_pipelines_with_atleast_one_replica_reported_count` vs `..._num_pipelines_with_atleast_one_replica_reported_threshold` | [SCM safe mode progress](../metrics/safe_mode.md) | as is |
| Time spent in safe mode | `safe_mode_metrics_scm_safe_mode_exit_duration_ms` | [SCM safe mode progress](../metrics/safe_mode.md) | as is, `ms` |
| Datanodes known and healthy | `scm_node_manager_in_service_healthy_nodes`, `scm_node_manager_all_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max` |
| Pipelines being created | `scm_pipeline_metrics_num_pipeline_created` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | `increase(...[1h])` |
| Containers by state | `scm_container_metrics_total_containers` | [SCM container state and reports](../metrics/scm_container.md) | `max` |
| Reports arriving for the rules | `event_queue_container_report_for_container_report_handler_done` | [SCM and Recon event queue](../metrics/event_queue.md) | `rate`, by instance |

# Panels to build
* SCM safe mode state (stat or state timeline per SCM, `short`).
* One progress panel per rule: current count and threshold on the same chart (timeseries, `short`).
* Exit duration of the last start (stat, `ms`).

# Examples
* Safe mode state per SCM
```promql
max by (instance) (safe_mode_metrics_scm_in_safe_mode)
```
* Registered datanodes compared with the required number
```promql
max by (instance) (safe_mode_metrics_current_registered_datanodes_count)
max by (instance) (safe_mode_metrics_num_required_datanodes_threshold)
```
* Container rule progress, current and threshold
```promql
max by (instance) (safe_mode_metrics_current_containers_with_one_replica_reported_count)
max by (instance) (safe_mode_metrics_num_container_with_one_replica_reported_threshold)
```
* Healthy pipelines versus threshold
```promql
max by (instance) (safe_mode_metrics_current_healthy_pipelines_count)
max by (instance) (safe_mode_metrics_num_healthy_pipelines_threshold)
```
* Last exit duration
```promql
max by (instance) (safe_mode_metrics_scm_safe_mode_exit_duration_ms)
```
* Container reports handled per second (is anything arriving)
```promql
sum by (instance) (rate(event_queue_container_report_for_container_report_handler_done[1m]))
```

# Watch out
* Each SCM has its own safe mode state; chart per instance, never sum.
* Container and datanode current counts only grow during safe mode and restart at 0 when SCM restarts. After exit they stay flat; that is not a broken chart.

# See also
* [SCM node health and decommission](scm-node-health-decommission.md) - datanode states after startup
* [SCM pipelines](scm-pipelines.md) - pipeline creation after startup
* [SCM containers and Replication Manager](scm-containers-replication-manager.md) - container state
