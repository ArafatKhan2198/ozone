---
type: Ozone Monitoring Topic
title: SCM container balancer
description: Container balancer iterations, container moves, data moved and unbalanced datanodes; reported by the SCM leader that runs the balancer.
tags:
- scm
- balancer
- container-moves
- leader
- datanode
x-ozone-aliases:
- container balancer
- balancer
- rebalance
- data moved
- container moves
- unbalanced datanodes
- over-utilized
- under-utilized
- balancer stuck
- uneven disk usage
x-ozone-groups:
  primary:
  - container_balancer
  secondary:
  - scm_node
  - replication_manager
x-ozone-not:
- term: rate() or increase() on *_in_latest_iteration values
  why: they reset to 0 every iteration, resets are not restarts
  instead: plot as is
- term: container_balancer_metrics_data_size_moved_gb as bytes
  why: unit is GB, truncated per iteration, small moves read 0
  instead: data_size_moved_bytes_in_latest_iteration
- term: sum across SCMs
  why: only the SCM running the balancer has non-zero values
  instead: max across SCMs
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is the container balancer running and finishing iterations?
* How many container moves were scheduled, completed, failed or timed out?
* How much data did the last iteration move?
* How many datanodes are still unbalanced?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Iterations | `container_balancer_metrics_num_iterations` | [Container balancer progress](../metrics/container_balancer.md) | `max(increase(...[1h]))` |
| Moves | `container_balancer_metrics_num_container_moves_scheduled`, `_completed`, `_failed`, `_timeout` | [Container balancer progress](../metrics/container_balancer.md) | `max(increase(...[1h]))` |
| Moves in current iteration | `container_balancer_metrics_num_container_moves_completed_in_latest_iteration`, `_scheduled_in_latest_iteration` | [Container balancer progress](../metrics/container_balancer.md) | `max(...)`, as is |
| Data moved | `container_balancer_metrics_data_size_moved_bytes_in_latest_iteration`, `_data_size_moved_gb` | [Container balancer progress](../metrics/container_balancer.md) | bytes as is; GB `increase` over a day |
| Imbalance left | `container_balancer_metrics_num_datanodes_unbalanced`, `_data_size_unbalanced_gb`, `_num_datanodes_involved_in_latest_iteration` | [Container balancer progress](../metrics/container_balancer.md) | `max(...)`, as is |
| Datanodes in scope | `scm_node_manager_in_service_healthy_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max` |
| Replication work from moves | `replication_manager_metrics_inflight_replication`, `_replication_cmds_sent_total` | [Replication Manager health](../metrics/replication_manager.md) | `max`; `sum(rate())` |

# Panels to build
* Moves completed, failed, timed out per hour (timeseries, `short`).
* Data moved in latest iteration (stat, `bytes`).
* Datanodes unbalanced, unbalanced GB (timeseries, `short`).
* Iterations per hour (stat, `short`).

# Examples
* Iterations finished per hour
```promql
max(increase(container_balancer_metrics_num_iterations[1h]))
```
* Container moves completed per hour
```promql
max(increase(container_balancer_metrics_num_container_moves_completed[1h]))
```
* Moves failed per hour
```promql
max(increase(container_balancer_metrics_num_container_moves_failed[1h]))
```
* Data moved in the latest iteration
```promql
max(container_balancer_metrics_data_size_moved_bytes_in_latest_iteration)
```
* Datanodes still unbalanced
```promql
max(container_balancer_metrics_num_datanodes_unbalanced)
```
* Replication commands sent per second
```promql
sum(rate(replication_manager_metrics_replication_cmds_sent_total[5m]))
```

# Watch out
* All zeros mean the balancer is not running or has not finished a run; flat is not a broken chart.
* `*_in_latest_iteration` values read 0 while an iteration is starting.
* Healthy datanode count is the same on every SCM and Recon: use `max`.

# See also
* [SCM containers and Replication Manager](scm-containers-replication-manager.md) - replication health during moves
* [SCM datanode health and decommission](scm-node-health-decommission.md) - node states
