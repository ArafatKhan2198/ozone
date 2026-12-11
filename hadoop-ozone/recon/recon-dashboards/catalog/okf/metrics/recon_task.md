---
type: Ozone Metric Group
title: Recon task processing
description: How Recon buffers OM update events and how long each Recon task (container key mapper, file size count, namespace summary, OM table insight) takes to process them; reported by Recon.
tags:
- recon
- task
- om-sync
- latency
- backlog
x-ozone-group: recon_task
x-ozone-services:
- recon
x-ozone-prefixes:
- recon_task_controller_
- recon_task_metrics_
- recon_task_status_
x-ozone-aliases:
- Recon task
- task controller
- event buffer
- OM update events
- reprocess
- delta processing
- ContainerKeyMapperTask
- FileSizeCountTask
- NSSummaryTask
- OmTableInsightTask
- Recon falling behind
- task status
x-ozone-metrics: 30
x-ozone-review:
  reviewed: 30
  low_confidence: 0
  unresolved: 0
  never_update: 1
x-ozone-not:
- term: rate() on task_status_metrics_last_updated_seq_number
  why: it is a stored value, set to -1 after a failed run and 0 on reprocess, so it goes down
  instead: plot per task as is
- term: event_current_queue_size as an event count
  why: it counts event batches in the queue, not events
  instead: event_buffered_count minus total_event_count for events still queued
- term: a flat avg_time of a task as current activity
  why: avg_time keeps its last value while idle
  instead: read it together with rate of the matching num_ops
x-ozone-prefer:
- For OM to Recon sync fetch and full snapshot download use recon_sync; this group is the processing after the data arrives.
- For the Recon container health task's own success, failure and duration use container_health.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ReconTaskControllerImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/tasks/ReconTaskControllerImpl.java
  title: ReconTaskControllerImpl.java
- id: ReconTaskMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskMetrics.java
  title: ReconTaskMetrics.java
- id: ReconTaskControllerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskControllerMetrics.java
  title: ReconTaskControllerMetrics.java
- id: OMUpdateEventBuffer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/tasks/OMUpdateEventBuffer.java
  title: OMUpdateEventBuffer.java
- id: ReconTaskStatusMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskStatusMetrics.java
  title: ReconTaskStatusMetrics.java
---

# Overview

ReconTaskControllerMetrics (updated by OMUpdateEventBuffer and ReconTaskControllerImpl) counts OM update events accepted into, dropped from and taken out of the Recon event buffer, and counts reprocess runs and their failures. ReconTaskMetrics (updated in ReconTaskControllerImpl) adds one set of metrics per task, the task name being part of the metric name: delta_processing_duration_<task> (time for one OM delta batch), delta_processing_success_<task> (batches processed), reprocess_duration_<task> (full rebuild, including executor queue time). ReconTaskStatusMetrics reads the Recon task status table at each scrape and gives the last run timestamp and last OM sequence number per task, labeled by type. Recon is a single instance.

# Use for
* Is Recon keeping up with OM updates (queue size, buffered minus polled events, dropped events)
* Processing time and rate of OM delta batches per Recon task
* How long a full reprocess of each task takes and how often it runs
* Staleness of each Recon task (time since last run)
* Failed reprocess runs (checkpoint, execution, staged database)

# Watch out
* Not: rate() on task_status_metrics_last_updated_seq_number. Why: it is a stored value, set to -1 after a failed run and 0 on reprocess, so it goes down. Instead: plot per task as is.
* Not: event_current_queue_size as an event count. Why: it counts event batches in the queue, not events. Instead: event_buffered_count minus total_event_count for events still queued.
* Not: a flat avg_time of a task as current activity. Why: avg_time keeps its last value while idle. Instead: read it together with rate of the matching num_ops.
* Prefer: For OM to Recon sync fetch and full snapshot download use recon_sync; this group is the processing after the data arrives.
* Prefer: For the Recon container health task's own success, failure and duration use container_health.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `recon_task_controller_metrics_event_buffered_count` | counter | count | - | Total number of OM update events (sum of event counts of batches and reinit events) accepted into the Recon event buffer queue since start. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:66 |
| `recon_task_controller_metrics_event_current_queue_size` | gauge | count | - | Number of event batches currently in the Recon event buffer queue (queue length, not event count). Set on every offer and poll. | Plot as is. A value near the queue capacity means Recon tasks are falling behind OM updates. | reviewed | ReconTaskControllerMetrics.java:64 |
| `recon_task_controller_metrics_event_drop_count` | counter | count | - | Total events rejected because the event buffer queue was full, counted by event count of each dropped item. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. Any increase means lost OM updates and a likely full reprocess. | reviewed | ReconTaskControllerMetrics.java:70 |
| `recon_task_controller_metrics_reprocess_checkpoint_failures` | counter | count | - | Number of reprocess runs that failed while creating the checkpoint. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:77 |
| `recon_task_controller_metrics_reprocess_execution_failures` | counter | count | - | Number of reprocess runs that failed with an error while executing the tasks. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:80 |
| `recon_task_controller_metrics_reprocess_stage_database_failures` | counter | count | - | Number of reprocess runs where replacing the staged database failed. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:83 |
| `recon_task_controller_metrics_reprocess_success_count` | counter | count | - | Number of reprocess runs that completed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:87 |
| `recon_task_controller_metrics_total_event_count` | counter | count | - | Total events taken out of the event buffer queue for processing since start (event count, not batches). Despite the description it counts polled events. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. Compare with event_buffered_count; the gap is events still queued. | reviewed | ReconTaskControllerMetrics.java:73 |
| `recon_task_controller_metrics_total_reprocess_submitted_to_queue` | counter | count | - | Number of reinitialization (reprocess) events submitted to the event queue. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskControllerMetrics.java:90 |
| `recon_task_metrics_num_tasks_tracked` | counter | count | - | Declared as the number of unique tasks tracked, but nothing increments it, so it stays 0. | Do not chart; always 0. It is a counter in name only. | reviewed | ReconTaskMetrics.java:50 |
| `recon_task_metrics_task_delta_processing_duration_container_key_mapper_task_fso` | rate | ms | avg_time, num_ops | Time in ms for task container_key_mapper_task_fso to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_duration_container_key_mapper_task_obs` | rate | ms | avg_time, num_ops | Time in ms for task container_key_mapper_task_obs to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_duration_file_size_count_task_fso` | rate | ms | avg_time, num_ops | Time in ms for task file_size_count_task_fso to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_duration_file_size_count_task_obs` | rate | ms | avg_time, num_ops | Time in ms for task file_size_count_task_obs to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_duration_ns_summary_task` | rate | ms | avg_time, num_ops | Time in ms for task ns_summary_task to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_duration_om_table_insight_task` | rate | ms | avg_time, num_ops | Time in ms for task om_table_insight_task to process one OM delta batch, measured around task.call(). Rate metric: num_ops counts batches, avg_time is the mean ms in the last interval. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:250 |
| `recon_task_metrics_task_delta_processing_success_container_key_mapper_task_fso` | counter | count | - | Number of OM delta batches task container_key_mapper_task_fso processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_delta_processing_success_container_key_mapper_task_obs` | counter | count | - | Number of OM delta batches task container_key_mapper_task_obs processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_delta_processing_success_file_size_count_task_fso` | counter | count | - | Number of OM delta batches task file_size_count_task_fso processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_delta_processing_success_file_size_count_task_obs` | counter | count | - | Number of OM delta batches task file_size_count_task_obs processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_delta_processing_success_ns_summary_task` | counter | count | - | Number of OM delta batches task ns_summary_task processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_delta_processing_success_om_table_insight_task` | counter | count | - | Number of OM delta batches task om_table_insight_task processed successfully. | Counter: use increase() or rate(); Recon is a single instance, so no cross-node combining. | reviewed | ReconTaskMetrics.java:240 |
| `recon_task_metrics_task_reprocess_duration_container_key_mapper_task_fso` | rate | ms | avg_time, num_ops | Time in ms for task container_key_mapper_task_fso reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_metrics_task_reprocess_duration_container_key_mapper_task_obs` | rate | ms | avg_time, num_ops | Time in ms for task container_key_mapper_task_obs reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_metrics_task_reprocess_duration_file_size_count_task_fso` | rate | ms | avg_time, num_ops | Time in ms for task file_size_count_task_fso reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_metrics_task_reprocess_duration_file_size_count_task_obs` | rate | ms | avg_time, num_ops | Time in ms for task file_size_count_task_obs reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_metrics_task_reprocess_duration_ns_summary_task` | rate | ms | avg_time, num_ops | Time in ms for task ns_summary_task reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_metrics_task_reprocess_duration_om_table_insight_task` | rate | ms | avg_time, num_ops | Time in ms for task om_table_insight_task reprocess, from submit until completion, so it includes executor queue time. Rate metric: num_ops counts reprocess runs, avg_time is the mean ms. | num_ops: rate()/increase(). avg_time: gauge, plot as is, never rate(); keeps old value while idle. | reviewed | ReconTaskMetrics.java:270 |
| `recon_task_status_metrics_last_updated_seq_number` | gauge | other | - | OM DB sequence number last processed by the Recon task named in the tag 'type', read from the Recon task status table at each scrape. Exported as a counter but is a stored value that is set to -1 on failed runs, so it can go down. | Plot per task as is. Lag against OM's latest sequence number shows how far a task is behind. | reviewed | ReconTaskStatusMetrics.java:44 |
| `recon_task_status_metrics_last_updated_timestamp` | gauge | ms | - | Time the Recon task named in the tag 'type' last ran, from the task status table, read at each scrape. Epoch value in ms. | Plot as is, or time()*1000 minus value for staleness. One series per task. | reviewed | ReconTaskStatusMetrics.java:42 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `recon_task_metrics_num_tasks_tracked` | Declared as the number of unique tasks tracked, but nothing increments it, so it stays 0. |

# Examples

* OM delta batches per second, namespace summary task (unit `ops`)

```promql
sum(rate(recon_task_metrics_task_delta_processing_duration_ns_summary_task_num_ops[5m]))
```

* Delta batch processing time per task (unit `ms`)

```promql
{__name__=~"recon_task_metrics_task_delta_processing_duration_.*_avg_time"}
```

* Events still waiting in the Recon buffer (unit `short`)

```promql
recon_task_controller_metrics_event_buffered_count - recon_task_controller_metrics_total_event_count
```

* Time since each Recon task or sync last ran (unit `ms`)

```promql
time() * 1000 - recon_task_status_metrics_last_updated_timestamp
```

# See also
* [Recon OM sync](recon_sync.md) - related group
* [Recon container health task](container_health.md) - related group
* [Recon namespace summary tree](ns_summary.md) - related group
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic

# Sources

* [ReconTaskControllerImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/tasks/ReconTaskControllerImpl.java)
* [ReconTaskMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskMetrics.java)
* [ReconTaskControllerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskControllerMetrics.java)
* [OMUpdateEventBuffer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/tasks/OMUpdateEventBuffer.java)
* [ReconTaskStatusMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconTaskStatusMetrics.java)
