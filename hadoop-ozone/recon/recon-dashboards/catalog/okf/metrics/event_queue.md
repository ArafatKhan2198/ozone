---
type: Ozone Metric Group
title: SCM and Recon event queue
description: Backlog, throughput and failures of the internal event queue (datanode reports, node and pipeline state events, safe mode events) per handler, reported by SCM and Recon.
tags:
- scm
- recon
- event-queue
- backlog
- reports
x-ozone-group: event_queue
x-ozone-services:
- recon
- scm
x-ozone-prefixes:
- event_queue_container_
- event_queue_node_
- event_queue_pipeline_
x-ozone-aliases:
- event queue
- EventQueue
- event backlog
- report handler
- container report queue
- node report handler
- queued events
- dropped reports
- slow report handling
- handler failures
- pending events
x-ozone-metrics: 238
x-ozone-review:
  reviewed: 238
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: dropped, long_execution or long_wait_in_queue for any handler except container report and incremental container report
  why: single-thread executors never update them
  instead: queued, scheduled, done, failed
- term: sum the same event pair across SCM instances to get one cluster total
  why: every SCM processes its own datanode reports and Recon has its own copy
  instead: chart by instance, or by component
x-ozone-prefer:
- For safe mode rule progress and state use safe_mode; the node_registration_container_report_for_* and pipeline_report_for_*_safe_mode_rule pairs here only show events arriving.
- For datanode commands waiting for delivery use datanode_queue; this group counts internal SCM and Recon events.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: FixedThreadPoolWithAffinityExecutor
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/events/FixedThreadPoolWithAffinityExecutor.java
  title: FixedThreadPoolWithAffinityExecutor.java
- id: SingleThreadExecutor
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/events/SingleThreadExecutor.java
  title: SingleThreadExecutor.java
---

# Overview

EventQueue (hadoop-hdds/framework) delivers events inside SCM and Recon. Each pair of event type and handler gets one executor, and the executor publishes 7 counters named event_queue_<event>_for_<handler>_<stat>: queued (submitted), scheduled (a worker started it), done (handler returned), failed (handler threw), dropped, long_execution and long_wait_in_queue. Only SCM (scm1, scm2, scm3) and Recon (recon:9888) report them; DataNodes and OM do not. A pair whose handler is named recon_* exists only on Recon. Most handlers use SingleThreadExecutor, which updates queued, scheduled, done and failed only. dropped, long_execution and long_wait_in_queue are updated only by FixedThreadPoolWithAffinityExecutor, used for the container report and incremental container report handlers (SCM and Recon; on Recon the handler names are recon_container_report_handler and recon_incremental_container_report_handler). Even there, dropped counts full container reports only and stays 0 for incremental reports. For every other pair these three stats stay 0.

# Use for
* Event backlog of one handler (queued minus done minus failed), for example the container report or node report handler
* Datanode report handling rate on SCM and on Recon
* Failed events per handler (alert on any increase)
* Dropped container reports and slow report handling under load
* Which services process which events (SCM versus Recon)

# Watch out
* Not: dropped, long_execution or long_wait_in_queue for any handler except container report and incremental container report. Why: single-thread executors never update them. Instead: queued, scheduled, done, failed.
* Not: sum the same event pair across SCM instances to get one cluster total. Why: every SCM processes its own datanode reports and Recon has its own copy. Instead: chart by instance, or by component.
* Prefer: For safe mode rule progress and state use safe_mode; the node_registration_container_report_for_* and pipeline_report_for_*_safe_mode_rule pairs here only show events arriving.
* Prefer: For datanode commands waiting for delivery use datanode_queue; this group counts internal SCM and Recon events.

# Metrics

Metric names are `event_queue_<pair>_<stat>`. Meaning of each stat (example from the first pair):
* `done`: Number of events whose handler returned without throwing. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `dropped`: Number of events dropped by a custom bounded queue when the event was added. Only updated by the fixed-thread-pool executor, and only when its queue reports drops; stays 0 for single-thread executors. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `failed`: Number of events whose handler threw an exception. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `long_execution`: Number of events whose total time from creation to end of handling exceeded the execution threshold. The time is measured from the event create time, so it includes queue wait, not only handler time. Only updated by the fixed-thread-pool executor for events that carry a create time; stays 0 for single-thread executors. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `long_wait_in_queue`: Number of events that waited in the queue longer than the queue wait threshold before a worker picked them up. Only updated by the fixed-thread-pool executor for events that carry a create time; stays 0 for single-thread executors. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `queued`: Number of events submitted to this executor, counted in onMessage before they are put on a queue or thread pool. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).
* `scheduled`: Number of events a worker thread has started to handle. It increments just before the handler runs. The executor is the one for pair 'close_container_for_close_container_event_handler' (event type, then 'for', then handler).

| Event and handler (replace `<pair>`) | Stats present | Never update |
|---|---|---|
| `close_container_for_close_container_event_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `cmd_status_report_for_command_status_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `container_actions_for_container_actions_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `container_registration_report_for_ec_container_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `container_registration_report_for_ratis_container_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `container_report_for_container_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `container_report_for_recon_container_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `datanode_command_for_recon_node_manager` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `datanode_command_for_scm_node_manager` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `datanode_command_queue_updated_for_datanode_command_count_updated_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `dead_node_for_dead_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `dead_node_for_recon_dead_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `delete_block_status_for_deleted_block_log_impl` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `incremental_container_report_for_incremental_container_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `incremental_container_report_for_recon_incremental_container_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `new_node_for_new_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `new_node_for_recon_new_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `node_address_update_for_node_address_update_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `node_registration_container_report_for_data_node_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `node_registration_container_report_for_ec_min_data_node_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `node_report_for_node_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `open_pipeline_for_healthy_pipeline_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `pipeline_actions_for_pipeline_action_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `pipeline_report_for_one_replica_pipeline_safe_mode_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `pipeline_report_for_pipeline_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `pipeline_report_for_recon_pipeline_report_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `reconcile_container_for_reconcile_container_event_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `replication_manager_notify_for_replication_manager_event_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `retriable_datanode_command_for_scm_node_manager` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `stale_node_for_recon_stale_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `stale_node_for_stale_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `start_admin_on_node_for_start_datanode_admin_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `statemachine_ready_for_state_machine_ready_rule` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |
| `unhealthy_to_healthy_node_for_unhealthy_to_healthy_node_handler` | done, dropped, failed, long_execution, long_wait_in_queue, queued, scheduled | 3 of 7 |


# Examples

* Container report backlog per SCM (unit `short`)

```promql
sum by (instance) (event_queue_container_report_for_container_report_handler_queued) - sum by (instance) (event_queue_container_report_for_container_report_handler_done) - sum by (instance) (event_queue_container_report_for_container_report_handler_failed) - sum by (instance) (event_queue_container_report_for_container_report_handler_dropped)
```

* Node reports handled per second, SCM versus Recon (unit `ops`)

```promql
sum by (component) (rate(event_queue_node_report_for_node_report_handler_done[1m]))
```

* Failed node report events in 5 minutes (unit `short`)

```promql
sum by (instance) (increase(event_queue_node_report_for_node_report_handler_failed[5m]))
```

* Container reports that waited too long in the queue (unit `short`)

```promql
sum by (instance) (increase(event_queue_container_report_for_container_report_handler_long_wait_in_queue[5m]))
```

# See also
* [SCM safe mode progress](safe_mode.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [Recon datanode protocol](recon_datanode.md) - related group
* [DataNode command and report queues](datanode_queue.md) - related group
* [SCM and Recon event queue backlog](../topics/event-queues.md) - topic
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic
* [SCM datanode health and decommission](../topics/scm-node-health-decommission.md) - topic
* [SCM safe mode](../topics/scm-safe-mode.md) - topic

# Sources

* [FixedThreadPoolWithAffinityExecutor.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/events/FixedThreadPoolWithAffinityExecutor.java)
* [SingleThreadExecutor.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/events/SingleThreadExecutor.java)
