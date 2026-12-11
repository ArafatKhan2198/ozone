---
type: Ozone Monitoring Topic
title: OM key deletion and lifecycle
description: Progress, backlog and errors of the OM key, directory and snapshot deletion services and the lifecycle (expiration) service, plus the DataNode block deletion that follows.
tags:
- om
- deletion
- lifecycle
- backlog
- reclaim
x-ozone-aliases:
- key deletion
- directory deletion
- deleting service
- purge
- OM space reclaim
- OM deletion backlog
- stuck deletion
- lifecycle
- expiration
x-ozone-groups:
  primary:
  - deleting_service
  - key_lifecycle
  secondary:
  - om_metrics
  - block_deleting
x-ozone-not:
- term: sum across OMs of deleting_service num_keys_purged, num_dirs_purged and om_metrics num_key_deletes
  why: purge requests are applied on every OM, so a sum multiplies the value
  instead: max across OMs, or one OM
- term: rate() of deleting_service *_last gauges and *_in_interval gauges
  why: '*_last hold one run; *_in_interval reset to 0 every 24 hours'
  instead: plot as is, max across OMs
- term: key_lifecycle_service_metrics_num_* as a current level
  why: they are cumulative since OM start
  instead: increase() over the window
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is the key or directory deleting service running or stalled?
* How many keys, directories and bytes were reclaimed per run or in the last 24 hours?
* Is the deletion backlog growing (sent for purge versus purged)?
* How many keys did lifecycle rules delete or rename, and did lifecycle tasks fail?
* Are blocks still waiting for deletion on DataNodes?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Last key-deleting run age | `deleting_service_metrics_kds_last_run_timestamp` (epoch ms), `_dds_last_run_timestamp` | [OM key and directory deletion](../metrics/deleting_service.md) | `time() - max(...)/1000` |
| Keys sent for purge vs purged | `deleting_service_metrics_num_keys_sent_for_purge`, `_num_keys_purged` | [OM key and directory deletion](../metrics/deleting_service.md) | `max(rate())`; gap = backlog |
| Per-run results | `deleting_service_metrics_aos_keys_reclaimed_last`, `_aos_keys_not_reclaimable_last`, `_aos_reclaimed_size_last` | [OM key and directory deletion](../metrics/deleting_service.md) | gauge, `max` |
| Reclaimed in last 24 h | `deleting_service_metrics_keys_reclaimed_in_interval`, `_reclaimed_size_in_interval` | [OM key and directory deletion](../metrics/deleting_service.md) | gauge, `max`; resets daily |
| Service run duration | `om_performance_metrics_key_deleting_service_latency_ms` (also `_directory_...`) | [OM request latency breakdown](../metrics/om_performance.md) | gauge, `ms` |
| Keys deleted, failures | `om_metrics_num_key_deletes`, `om_metrics_num_key_delete_fails` | [OM request counters](../metrics/om_metrics.md) | `max(rate())` |
| Lifecycle deletes, failures | `om_metrics_num_key_lifecycle_deletes`, `_num_key_lifecycle_delete_fails` | [OM request counters](../metrics/om_metrics.md) | `max(rate())` |
| Lifecycle keys, bytes, tasks | `key_lifecycle_service_metrics_num_key_deleted`, `_size_key_deleted`, `_num_failure_task`, `_num_skipped_task` | [OM key lifecycle expiration](../metrics/key_lifecycle.md) | `max(increase([1h]))` |
| Lifecycle task duration | `key_lifecycle_service_metrics_task_latency_ms_avg_time` | [OM key lifecycle expiration](../metrics/key_lifecycle.md) | `max by (instance)`, `ms` |
| DataNode delete backlog | `block_deleting_service_metrics_total_pending_block_count`, `_success_count` | [DataNode block deletion](../metrics/block_deleting.md) | `sum` gauge; `rate()` of success |

# Panels to build
* Last deleting run age (`s`); sent vs purged (`ops`); reclaimed 24 h (stat, `bytes`).
* Lifecycle deleted and failed tasks per hour; pending DataNode blocks (`short`).

# Examples
* Age of the last KeyDeletingService run
```promql
time() - max(deleting_service_metrics_kds_last_run_timestamp) / 1000
```
* Keys purged per second (compare with `num_keys_sent_for_purge`)
```promql
max(rate(deleting_service_metrics_num_keys_purged[5m]))
```
* Bytes reclaimed in the last 24 hour interval
```promql
max(deleting_service_metrics_reclaimed_size_in_interval)
```
* Keys deleted by lifecycle in the last hour
```promql
max(increase(key_lifecycle_service_metrics_num_key_deleted[1h]))
```
* Failed lifecycle tasks in the last hour
```promql
max(increase(key_lifecycle_service_metrics_num_failure_task[1h]))
```
* Blocks pending deletion on DataNodes
```promql
sum(block_deleting_service_metrics_total_pending_block_count)
```

# Watch out
* Deleting and lifecycle services run on the leader OM only (from code); expect zeros on followers and use `max`.
* `metrics_reset_time_stamp` is epoch seconds, other timestamps ms.
* Idle: flat counters are expected when nothing was deleted.

# See also
* [OM snapshots](om-snapshots.md) - snapshot purge and move-table-keys
* [OM request rates and latency](om-request-rates-latency.md) - delete request rate
