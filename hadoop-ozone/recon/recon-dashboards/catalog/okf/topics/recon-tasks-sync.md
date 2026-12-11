---
type: Ozone Monitoring Topic
title: Recon tasks and sync lag
description: Recon task runtime and failures, event buffer backlog, and sync with OM (delta, full snapshot) and SCM (container sync drift); reported by Recon.
tags:
- recon
- task
- sync
- lag
x-ozone-aliases:
- Recon lag
- Recon behind
- Recon out of sync
- Recon stale
- Recon task slow
- delta sync
- full snapshot
- reprocess
x-ozone-groups:
  primary:
  - recon_task
  - recon_sync
  secondary:
  - recon_scm
  - recon_datanode
  - ns_summary
  - event_queue
x-ozone-not:
- term: rate() on recon_task_status_metrics_last_updated_seq_number
  why: stored value, set to -1 on failed runs, so it can go down
  instead: plot per task as is
- term: event_current_queue_size as an event count
  why: it counts event batches
  instead: event_buffered_count minus total_event_count
- term: recon_task_metrics_num_tasks_tracked
  why: nothing increments it, always 0
  instead: count the per-task series
- term: sync status 0 as idle
  why: 0 only before the first sync
  instead: 2 = healthy, 3 = last sync failed
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is Recon keeping up with OM, how stale is each task
* How long does each Recon task take (delta, reprocess)
* Did any Recon reprocess or OM sync fail
* How often does Recon fall back to a full OM snapshot download
* Is Recon in sync with SCM (container drift)
* DataNode heartbeat rate reaching Recon

# Key metrics
Single Recon instance, no cross-node combining. `<task>` = `container_key_mapper_task_fso`/`_obs`, `file_size_count_task_fso`/`_obs`, `ns_summary_task`, `om_table_insight_task`.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Task staleness | `recon_task_status_metrics_last_updated_timestamp` | [Recon task processing](../metrics/recon_task.md) | `time()*1000 - metric` |
| Delta batch time per task | `recon_task_metrics_task_delta_processing_duration_<task>_avg_time` (ms) | same | gauge as is |
| Delta batches per second | `..._duration_<task>_num_ops` | same | `rate()` |
| Reprocess time per task | `recon_task_metrics_task_reprocess_duration_<task>_avg_time` (ms) | same | gauge as is |
| Event backlog, drops | `recon_task_controller_metrics_event_buffered_count`, `_total_event_count`, `_event_drop_count` | same | difference; `increase()` |
| Reprocess failures | `recon_task_controller_metrics_reprocess_execution_failures`, `_checkpoint_failures` | same | `increase()` |
| OM delta fetch / apply | `recon_sync_metrics_delta_fetch_success`, `_delta_fetch_failures`, `_delta_apply_failures` | [Recon OM sync](../metrics/recon_sync.md) | `rate()` / `increase()` |
| Full snapshot fallback | `recon_sync_metrics_full_db_fetch_requests`, `_snapshot_download_failures` | same | `increase()` |
| SCM sync state, drift | `recon_scm_container_sync_metrics_scm_container_sync_status`, `_<state>_container_count_drift` | [Recon SCM container sync](../metrics/recon_scm.md) | gauges as is |
| DataNode messages to Recon | `recon_datanode_protocol_counter` | [Recon datanode protocol](../metrics/recon_datanode.md) | `sum by (type) (rate())` |
| Invalid namespace tree | `ns_summary_metrics_invalid_tree_detection_count` | [Recon namespace summary tree](../metrics/ns_summary.md) | `increase()` |
| Recon report handlers | `event_queue_container_report_for_recon_container_report_handler_queued`/`_done` | [SCM and Recon event queue](../metrics/event_queue.md) | queued minus done |

# Panels to build
* Time since each task last ran (ms); delta batch time per task (ms).
* Queued and dropped events; sync and reprocess failures (1h).
* Full snapshot downloads; SCM sync status and drift.

# Examples
* Time since each task last ran
```promql
time() * 1000 - recon_task_status_metrics_last_updated_timestamp
```
* Events queued in the Recon buffer
```promql
recon_task_controller_metrics_event_buffered_count - recon_task_controller_metrics_total_event_count
```
* Delta batch time per task (ms)
```promql
{__name__=~"recon_task_metrics_task_delta_processing_duration_.*_avg_time"}
```
* Reprocess failures in one hour
```promql
increase(recon_task_controller_metrics_reprocess_execution_failures[1h])
```
* Full OM snapshot downloads in one hour
```promql
sum(increase(recon_sync_metrics_full_db_fetch_requests[1h]))
```
* SCM container count drift per state
```promql
{__name__=~"recon_scm_container_sync_metrics_.*_container_count_drift"}
```

# Watch out
* `avg_time` keeps its last value while idle; check `num_ops` rate before calling a task slow.
* Any `event_drop_count` increase means lost OM updates (likely full reprocess); frequent full snapshots mean delta sync fell behind.
* `delta_fetch_failures` misses RPCs that throw; also watch `delta_fetch_success` going flat.

# See also
* [Recon task processing](../metrics/recon_task.md) - task metrics
* [Recon OM sync](../metrics/recon_sync.md) - OM sync
* [SCM and Recon event queue](../metrics/event_queue.md) - Recon report handlers
