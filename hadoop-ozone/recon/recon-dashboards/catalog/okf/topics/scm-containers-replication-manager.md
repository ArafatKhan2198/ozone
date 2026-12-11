---
type: Ozone Monitoring Topic
title: SCM containers and Replication Manager
description: Container counts by state and Replication Manager health (under-, over-replicated, missing, in-flight replication); Replication Manager runs on the SCM leader only.
tags:
- scm
- container
- replication
- replication-manager
- health
x-ozone-aliases:
- container state
- open containers
- closed containers
- quasi closed
- under-replicated
- over-replicated
- missing containers
- replication manager
- in-flight replication
x-ozone-groups:
  primary:
  - scm_container
  - replication_manager
  secondary:
  - container_balancer
  - scm_pipeline
  - event_queue
  - container_health
x-ozone-not:
- term: sum across SCMs of replication_manager_metrics_* gauges
  why: only the leader runs it; followers and Recon report 0, a former leader keeps its last report
  instead: the current leader's series; max is safe only for counters and queue sizes
- term: adding the health labels (under_replicated + missing + ...) as one total
  why: labels can overlap, a container may carry several
  instead: one line per label
- term: replication_manager_metrics_unhealthy_containers as all unhealthy containers
  why: it counts only containers needing UNHEALTHY replicas to reach the replica count
  instead: the individual label gauges
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many containers are open, closing, closed or quasi-closed?
* Are there under-replicated, over-replicated, missing or mis-replicated containers?
* How much replication and deletion work is in flight, and is it timing out?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Containers by state | `scm_container_metrics_open_containers`, `_closing_containers`, `_closed_containers`, `_quasi_closed_containers`, `_total_containers` | [SCM container state and reports](../metrics/scm_container.md) | `max(...)` |
| Under, over, missing, mis-replicated | `replication_manager_metrics_under_replicated_containers`, `_over_replicated_containers`, `_missing_containers`, `_mis_replicated_containers` | [Replication Manager health](../metrics/replication_manager.md) | `max(...)`, one line each |
| In-flight work | `replication_manager_metrics_inflight_replication`, `_inflight_deletion` | [Replication Manager health](../metrics/replication_manager.md) | `max` |
| Queues, stuck quasi-closed | `replication_manager_metrics_under_replicated_queue_size`, `_over_replicated_queue_size`, `_stuck_quasi_closed_containers` | [Replication Manager health](../metrics/replication_manager.md) | `max` |
| Commands and timeouts | `replication_manager_metrics_replication_cmds_sent_total`, `_deletion_cmds_sent_total`, `_replica_create_timeout_total` | [Replication Manager health](../metrics/replication_manager.md) | `sum(rate(...[5m]))` or `increase` |
| Container reports processed | `scm_container_manager_metrics_num_container_reports_processed_successful`, `_failed` | [SCM container state and reports](../metrics/scm_container.md) | `rate`; failed `increase(...[1h])` |
| Report event backlog | `event_queue_container_report_for_container_report_handler_queued`, `_done`, `_failed` | [SCM and Recon event queue](../metrics/event_queue.md) | difference per instance |
| Balancer moves | `container_balancer_metrics_num_container_moves_completed` | [Container balancer progress](../metrics/container_balancer.md) | `max(increase(...[1h]))` |
| Pipelines created | `scm_pipeline_metrics_num_pipeline_created` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | `increase`, `{component="scm"}` |
| Recon task runs | `container_health_task_metrics_run_failure_count` | [Recon container health task](../metrics/container_health.md) | `increase`; Recon only, counts task runs |

# Panels to build
* Container states, replication health, in-flight work and queues (timeseries, `short`).

# Examples
* Containers by state
```promql
max(scm_container_metrics_open_containers)
max(scm_container_metrics_closed_containers)
max(scm_container_metrics_quasi_closed_containers)
```
* Under-replicated, over-replicated and missing containers
```promql
max(replication_manager_metrics_under_replicated_containers)
max(replication_manager_metrics_over_replicated_containers)
max(replication_manager_metrics_missing_containers)
```
* Replication commands sent per second
```promql
sum(rate(replication_manager_metrics_replication_cmds_sent_total[5m]))
```

# Watch out
* `scm_container_metrics_*` are the same on every SCM (Recon does not export them); use `max`.
* `replication_manager_metrics_healthy_containers` is never set; do not chart it.
* Zeros are healthy. Recon exports `replication_manager_metrics_*` but its gauges stay 0.

# See also
* [SCM datanode health and decommission](scm-node-health-decommission.md) - dead nodes cause under-replication
* [SCM container balancer](scm-container-balancer.md) - moves create replication work
* [SCM pipelines](scm-pipelines.md) - pipelines of open containers
