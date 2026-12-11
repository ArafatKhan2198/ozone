---
type: Ozone Metric Group
title: OM key lifecycle expiration
description: Work done by the OM key lifecycle service that expires or moves keys and aborts old multipart uploads under bucket lifecycle rules. Reported by the OM; only the leader does the work.
tags:
- om
- lifecycle
- expiration
- multipart
- bucket
x-ozone-group: key_lifecycle
x-ozone-services:
- om
x-ozone-prefixes:
- key_lifecycle_service_
x-ozone-aliases:
- lifecycle
- bucket lifecycle
- expiration rule
- KeyLifecycleService
- lifecycle configuration
- expire keys
- abort incomplete multipart upload
- key expiry
- lifecycle task
- S3 lifecycle
x-ozone-metrics: 13
x-ozone-review:
  reviewed: 13
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: raw value of the num_* and size_* gauges as a current level
  why: they are cumulative since OM start and only grow
  instead: increase() over the window
- term: task_latency_ms_avg_time with rate()
  why: it is already an average and holds its last value while idle
  instead: plot as is; weight by rate of task_latency_ms_num_ops to combine OMs
- term: num_multipart_uploads_aborted as all aborts
  why: it is added only when a bucket task finishes successfully
  instead: treat as a lower bound when tasks fail
x-ozone-prefer:
- For the OM deletion services that purge deleted keys, use deleting_service.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: KeyLifecycleServiceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/KeyLifecycleServiceMetrics.java
  title: KeyLifecycleServiceMetrics.java
---

# Overview

KeyLifecycleService on the OM runs one task per bucket per round, evaluates the bucket's lifecycle rules and deletes or renames expired keys and aborts stale multipart uploads. The counters (iterated, deleted, renamed, tasks) are cumulative since OM start and are exported as gauges. task_latency_ms is a rate stat that is sampled only for successful tasks. Only the OM running the service has non-zero values.

# Use for
* How many keys and bytes lifecycle rules delete or rename over a time range
* Lifecycle task success, failure and skipped-because-still-running counts
* Duration of a bucket lifecycle task
* Keys, directories and multipart uploads scanned over a time range

# Watch out
* Not: raw value of the num_* and size_* gauges as a current level. Why: they are cumulative since OM start and only grow. Instead: increase() over the window.
* Not: task_latency_ms_avg_time with rate(). Why: it is already an average and holds its last value while idle. Instead: plot as is; weight by rate of task_latency_ms_num_ops to combine OMs.
* Not: num_multipart_uploads_aborted as all aborts. Why: it is added only when a bucket task finishes successfully. Instead: treat as a lower bound when tasks fail.
* Prefer: For the OM deletion services that purge deleted keys, use deleting_service.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `key_lifecycle_service_metrics_num_dir_deleted` | gauge | count | - | Directories deleted by lifecycle tasks since OM start. Added to by incNumDirDeleted (also updated by failed tasks, per the code comment). | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_dir_iterated` | gauge | count | - | Directories scanned by lifecycle tasks since OM start, updated by both successful and failed tasks. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_failure_task` | gauge | count | - | Lifecycle tasks (one per bucket per round) that failed, since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:44 |
| `key_lifecycle_service_metrics_num_key_deleted` | gauge | count | - | Keys deleted by lifecycle expiration rules since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_key_iterated` | gauge | count | - | Keys scanned by lifecycle tasks since OM start, updated by both successful and failed tasks. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_key_renamed` | gauge | count | - | Keys renamed (moved to trash) by lifecycle rules since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_multipart_uploads_aborted` | gauge | count | - | Incomplete multipart uploads aborted by lifecycle rules since OM start. Added only when a bucket task finishes successfully (onSuccess), so aborts done by a task that later fails are not counted. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_multipart_uploads_iterated` | gauge | count | - | Multipart uploads examined by lifecycle tasks since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_num_skipped_task` | gauge | count | - | Bucket tasks skipped because the previous round's task for that bucket had not finished (KeyLifecycleService.java:196). Since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:42 |
| `key_lifecycle_service_metrics_num_success_task` | gauge | count | - | Bucket lifecycle tasks that finished successfully, since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:44 |
| `key_lifecycle_service_metrics_size_key_deleted` | gauge | bytes | - | Total size in bytes of keys deleted by lifecycle rules since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_size_key_renamed` | gauge | bytes | - | Total size in bytes of keys renamed by lifecycle rules since OM start. | Monotonic in practice (only incremented, never reset except on OM restart), so use increase() or rate() over a window; max/sum across OMs only if all OMs run the service (only the leader normally does work). Do not plot the raw value as a current level. | reviewed | KeyLifecycleServiceMetrics.java:58 |
| `key_lifecycle_service_metrics_task_latency_ms` | rate | ms | avg_time, num_ops | Execution time in milliseconds of one successful lifecycle task for a bucket (Time.monotonicNow delta). Failed tasks are not sampled. ConcurrentMutableRate: num_ops is the number of successful tasks, avg_time the mean ms of the last interval with samples. | num_ops: rate() or increase(). avg_time: plot as is per node, never rate(); weight by rate(num_ops) to combine nodes. Only the OM running the service has samples. | reviewed | KeyLifecycleServiceMetrics.java:73 |

# Examples

* Keys deleted by lifecycle per hour (unit `short`)

```promql
max(increase(key_lifecycle_service_metrics_num_key_deleted[1h]))
```

* Failed lifecycle tasks in the last hour (unit `short`)

```promql
max(increase(key_lifecycle_service_metrics_num_failure_task[1h]))
```

* Lifecycle task duration per OM (unit `ms`)

```promql
max by (instance) (key_lifecycle_service_metrics_task_latency_ms_avg_time)
```

* Bytes deleted by lifecycle in the last day (unit `bytes`)

```promql
max(increase(key_lifecycle_service_metrics_size_key_deleted[1d]))
```

# See also
* [OM key and directory deletion](deleting_service.md) - related group
* [OM request counters](om_metrics.md) - related group
* [OM key deletion and lifecycle](../topics/om-key-deletion-lifecycle.md) - topic

# Sources

* [KeyLifecycleServiceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/KeyLifecycleServiceMetrics.java)
