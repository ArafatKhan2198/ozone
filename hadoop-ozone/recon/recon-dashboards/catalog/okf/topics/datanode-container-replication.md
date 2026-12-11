---
type: Ozone Monitoring Topic
title: DataNode container replication and reconstruction
description: Container replication, EC reconstruction, Merkle tree reconciliation and container scans on DataNodes, plus SCM command queues; reported by each DataNode.
tags:
- datanode
- replication
- ec
- reconciliation
- scanner
x-ozone-aliases:
- replication
- replicate container
- EC reconstruction
- reconcile
- merkle tree
- scanner
- on-demand scan
- replication backlog
- replication stuck
- replication failures
x-ozone-groups:
  primary:
  - replication_supervisor
  - ec_reconstruction
  secondary:
  - measured_replicator
  - container_merkle
  - on_demand
  - command_handler
x-ozone-not:
- term: num_queued_replications as tasks waiting only
  why: it counts queued plus running tasks
  instead: compare with max_replication_streams for saturation
- term: rate() on measured_replicator_*_time or queue_time as a duration
  why: they are cumulative milliseconds
  instead: increase(time) / increase(count) for a mean in ms
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many replication and reconstruction tasks are queued or running on each DataNode?
* Are replications succeeding, failing or timing out, and how much data do they move?
* Is replica reconciliation (Merkle tree diff) finding and repairing corruption?
* What has the on-demand scanner scanned and found unhealthy?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Queued or running tasks, pool size | `replication_supervisor_metrics_num_queued_replications`, `replication_supervisor_metrics_max_replication_streams` | [DataNode replication supervisor](../metrics/replication_supervisor.md) | `max by (instance)`, ratio for saturation |
| Success and failure counts | `replication_supervisor_metrics_num_success_replications`, `replication_supervisor_metrics_num_failure_replications` | [DataNode replication supervisor](../metrics/replication_supervisor.md) | cumulative gauges: `increase(...[1h])` |
| EC reconstructions | `ec_reconstruction_metrics_reconstruction_total`, `ec_reconstruction_metrics_reconstruction_fails_total` | [EC container reconstruction](../metrics/ec_reconstruction.md) | `increase`; coordinator only |
| Replication bytes moved | `measured_replicator_transferred_bytes` | [DataNode container replication tasks](../metrics/measured_replicator.md) | cumulative gauge: `rate` or `increase`, `Bps` |
| Replication task outcomes and duration | `measured_replicator_success`, `measured_replicator_failure`, `measured_replicator_success_time` | [DataNode container replication tasks](../metrics/measured_replicator.md) | `increase`; mean = time / success, `ms` |
| Reconciliation work | `container_merkle_tree_metrics_num_repair_container_diff`, `container_merkle_tree_metrics_num_merkle_tree_diff_failure` | [Container Merkle tree reconciliation](../metrics/container_merkle.md) | `increase(...[1h])` |
| On-demand scan | `on_demand_scanner_metrics_num_containers_scanned`, `on_demand_scanner_metrics_num_un_healthy_containers` | [On-demand container scanner](../metrics/on_demand.md) | `increase(...[1h])`; cumulative since start |
| SCM command queue and run time | `command_handler_metrics_queue_waiting_task_count`, `command_handler_metrics_avg_run_time_ms` | [DataNode SCM command handlers](../metrics/command_handler.md) | by `command` label, as is |

# Panels to build
* Queued tasks versus pool size per DataNode (`short`); replication successes and failures per hour.
* Replication bytes per second (`Bps`) and mean task duration (`ms`); EC reconstructions and repair diffs per hour.

# Examples
* Queued or running replication tasks per DataNode
```promql
max by (instance) (replication_supervisor_metrics_num_queued_replications)
```
* Mean successful replication duration, `ms`
```promql
sum by (instance) (increase(measured_replicator_success_time[1h])) / clamp_min(sum by (instance) (increase(measured_replicator_success[1h])), 1)
```
* Reconciliation diffs that needed repair
```promql
sum by (instance) (increase(container_merkle_tree_metrics_num_repair_container_diff[1h]))
```
* Replicate and reconstruct commands waiting for a handler
```promql
max by (instance) (command_handler_metrics_queue_waiting_task_count{command=~"replicateContainerCommand|reconstructECContainersCommand|reconcileContainerCommand"})
```

# Watch out
* Supervisor outcome counts, `measured_replicator_transferred_bytes`, `*_time` and the on-demand scanner counts are cumulative gauges: use `increase()`; they reset on restart. `command_handler` queue_waiting_task_count is the current queue length: chart as is.
* Only the DataNode that coordinates an EC reconstruction reports non-zero values.
* `on_demand_scanner_metrics_num_scan_iterations` never updates; use `num_containers_scanned`.
* `no_repair_container_diff` counts diffs where replicas already matched; it is not a problem signal.

# See also
* [Replication Manager health](../metrics/replication_manager.md) - what SCM asks DataNodes to do
* [DataNode volumes and disks](datanode-volumes-disks.md) - container data scanner and disk work
