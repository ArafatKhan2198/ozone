---
type: Ozone Monitoring Topic
title: SCM and Recon event queue backlog
description: Backlog, throughput and failures of the internal event queue per handler (container report, incremental container report, node report) in SCM and Recon, with report counters from SCM.
tags:
- event-queue
- scm
- recon
- backlog
- reports
x-ozone-aliases:
- event queue
- backlog
- report handler
- container report
- node report
- incremental container report
- ICR
- queue stuck
- slow reports
- failed events
x-ozone-groups:
  primary:
  - event_queue
  secondary:
  - scm_node
  - scm_container
  - safe_mode
  - recon_datanode
x-ozone-not:
- term: dropped, long_execution or long_wait_in_queue of any handler except container report and incremental container report
  why: single-thread executors never update them
  instead: queued, scheduled, done, failed
- term: summing one event pair across SCMs as a cluster total
  why: every SCM and Recon processes its own reports
  instead: chart by instance or by component
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is the container report, incremental container report or node report handler falling behind
* How many datanode reports per second does SCM or Recon handle
* Which event handler fails, and how often
* Are container reports dropped or waiting too long in the queue

# Key metrics
Names are `event_queue_<event>_for_<handler>_<stat>`. Counters of SCM and Recon only; DataNodes and OM have none. Backlog = `queued` minus `done` minus `failed`.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Container report backlog | `event_queue_container_report_for_container_report_handler_queued`, `_done`, `_failed` | [SCM and Recon event queue](../metrics/event_queue.md) | difference per instance |
| Incremental report backlog | `event_queue_incremental_container_report_for_incremental_container_report_handler_*` | same | same |
| Node report backlog | `event_queue_node_report_for_node_report_handler_*` | same | same |
| Recon handlers | `event_queue_container_report_for_recon_container_report_handler_*`, `..._incremental_container_report_for_recon_incremental_container_report_handler_*` | same | `rate()` of `_done` |
| Handler throughput | any `_done` | same | `sum by (component) (rate(...[1m]))` |
| Failures | any `_failed` | same | `increase()`, alert on any |
| Dropped, slow reports | `..._container_report_handler_dropped`, `_long_wait_in_queue`, `_long_execution` | same | `increase()`; container report and incremental container report handlers only |
| Reports processed (SCM) | `scm_node_manager_num_node_report_processed`, `_processing_failed` | [SCM datanode states](../metrics/scm_node.md) | `rate()` / `increase()` |
| Container reports (SCM) | `scm_container_manager_metrics_num_container_reports_processed_successful`, `_failed` | [SCM container state](../metrics/scm_container.md) | `rate()` / `increase()` |
| Safe mode | `safe_mode_metrics_scm_in_safe_mode` | [SCM safe mode](../metrics/safe_mode.md) | gauge 0/1 |
| Messages reaching Recon | `recon_datanode_protocol_counter` | [Recon datanode protocol](../metrics/recon_datanode.md) | `sum by (type) (rate())` |

# Panels to build
* Backlog of the three report handlers per instance (short).
* Reports handled per second, SCM versus Recon (ops); failed events (stat, 5m).
* Dropped and long-wait container reports; safe mode (stat).

# Examples
* Container report backlog per SCM
```promql
sum by (instance) (event_queue_container_report_for_container_report_handler_queued) - sum by (instance) (event_queue_container_report_for_container_report_handler_done) - sum by (instance) (event_queue_container_report_for_container_report_handler_failed)
```
* Node reports handled per second, SCM versus Recon
```promql
sum by (component) (rate(event_queue_node_report_for_node_report_handler_done[1m]))
```
* Failed container report events in 5 minutes
```promql
sum by (instance) (increase(event_queue_container_report_for_container_report_handler_failed[5m]))
```
* Container reports that waited too long
```promql
sum by (instance) (increase(event_queue_container_report_for_container_report_handler_long_wait_in_queue[5m]))
```
* Recon container reports handled per second
```promql
sum by (instance) (rate(event_queue_container_report_for_recon_container_report_handler_done[1m]))
```
* SCM safe mode state
```promql
max by (instance) (safe_mode_metrics_scm_in_safe_mode)
```

# Watch out
* Flat counters on an idle cluster are normal.
* Dropped events are also counted in `queued`: for the report handlers, backlog = `queued` minus `done`, `failed` and `dropped`.
* The safe mode rule pairs here (`..._safe_mode_rule`) only show arriving events; use the safe mode page for rule progress.

# See also
* [SCM and Recon event queue](../metrics/event_queue.md) - all handlers and stats
* [SCM safe mode](../metrics/safe_mode.md) - why SCM is in safe mode
* [DataNode command and report queues](../metrics/datanode_queue.md) - commands waiting for delivery
