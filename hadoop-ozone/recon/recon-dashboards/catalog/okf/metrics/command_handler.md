---
type: Ozone Metric Group
title: DataNode SCM command handlers
description: Per command type counts, queue depth, thread pool use and run time of the handlers that run SCM commands on a DataNode (close container, delete block, replicate and others).
tags:
- datanode
- scm
- commands
- queue
x-ozone-group: command_handler
x-ozone-services:
- datanode
x-ozone-prefixes:
- command_handler_metrics_
x-ozone-aliases:
- SCM commands
- closeContainerCommand
- replicateContainerCommand
- command backlog
- handler threads
- datanode commands
- command latency
x-ozone-metrics: 7
x-ozone-review:
  reviewed: 7
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on invocation_count or command_received_count
  why: they are exposed as gauges
  instead: increase() or delta() over a range
- term: total_run_time_ms as a lifetime total
  why: it is the total of the last published interval despite the name
  instead: treat it as an interval figure and do not rate() it
- term: avg_run_time_ms of 0 as a fast handler
  why: it is 0 or stale when the last interval had no samples, and handlers that do not track latency report 0
  instead: check invocation_count increase first
x-ozone-prefer:
- For SCM-side command and replication state use replication_manager or scm_datanode; this group is measured on the DataNode.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: CommandHandlerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/CommandHandlerMetrics.java
  title: CommandHandlerMetrics.java
- id: CloseContainerCommandHandler
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/CloseContainerCommandHandler.java
  title: CloseContainerCommandHandler.java
- id: CommandDispatcher
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/CommandDispatcher.java
  title: CommandDispatcher.java
---

# Overview

CommandHandlerMetrics on the DataNode has one series per command type (tag command, for example closeContainerCommand). command_received_count is counted in the CommandDispatcher before the handler runs and invocation_count inside the handler, so the gap is commands still queued or dropped. The two counts are cumulative values exposed as gauges, so use increase() on them. avg_run_time_ms and total_run_time_ms are taken from the last published interval of the handler's latency stat. The thread pool metrics are only emitted for handlers that have a thread pool.

# Use for
* SCM commands received and handled per DataNode and command type
* Backlog of a command handler (queued tasks)
* Handler thread pool saturation
* Handler run time per command type

# Watch out
* Not: rate() on invocation_count or command_received_count. Why: they are exposed as gauges. Instead: increase() or delta() over a range.
* Not: total_run_time_ms as a lifetime total. Why: it is the total of the last published interval despite the name. Instead: treat it as an interval figure and do not rate() it.
* Not: avg_run_time_ms of 0 as a fast handler. Why: it is 0 or stale when the last interval had no samples, and handlers that do not track latency report 0. Instead: check invocation_count increase first.
* Prefer: For SCM-side command and replication state use replication_manager or scm_datanode; this group is measured on the DataNode.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `command_handler_metrics_avg_run_time_ms` | gauge | ms | - | Mean run time in ms of the SCM command handler, read from the last published interval of the handler's own latency rate (lastStat), not a lifetime mean. One series per command type (tag Command). | Plot as is per datanode and command. Never rate(). Value can be stale or 0 when the last interval had no samples. Handlers that do not track latency may report 0. | reviewed | CommandHandlerMetrics.java:83 |
| `command_handler_metrics_command_received_count` | gauge | count | - | SCM commands of this type received by the datanode command dispatcher since start. Counted in CommandDispatcher before the handler runs. One series per command type (tag Command). | Cumulative value exposed as a gauge: use increase() or delta() over a range per datanode and command. | reviewed | CommandHandlerMetrics.java:90 |
| `command_handler_metrics_invocation_count` | gauge | count | - | Times the handler for this command type has actually run since start (counted inside the handler). One series per command type (tag Command). | Cumulative value exposed as a gauge: use increase() or delta() over a range. The gap to command_received_count is commands still queued or dropped. | reviewed | CommandHandlerMetrics.java:87 |
| `command_handler_metrics_queue_waiting_task_count` | gauge | count | - | Tasks of this command type queued and waiting for a handler thread right now. One series per command type (tag Command). | Plot as is per datanode and command; a persistently high value means the handler is backlogged. Do not rate(). | reviewed | CommandHandlerMetrics.java:85 |
| `command_handler_metrics_thread_pool_active_pool_size` | gauge | count | - | Threads of the handler's executor that are running a task now. Only emitted for handlers that have a thread pool (value is not negative). One series per command type. | Plot as is; compare with thread_pool_max_pool_size for saturation. Do not rate(). | reviewed | CommandHandlerMetrics.java:88-92 |
| `command_handler_metrics_thread_pool_max_pool_size` | gauge | count | - | Configured maximum thread count of the handler's executor. Only emitted for handlers that have a thread pool. One series per command type. | Plot as is, or divide active pool size by it for saturation. Do not rate(). | reviewed | CommandHandlerMetrics.java:91 |
| `command_handler_metrics_total_run_time_ms` | gauge | ms | - | Sum of handler run times in ms taken from the last published interval of the handler's latency rate (lastStat total), so it is not a lifetime total despite the name. One series per command type. | Plot as is per datanode and command. Do not rate() it and do not treat it as cumulative. Handlers that do not track latency may report 0. | reviewed | CommandHandlerMetrics.java:82 |

# Examples

* Commands handled per hour by type (unit `short`)

```promql
sum by (command) (increase(command_handler_metrics_invocation_count[1h]))
```

* Commands received but not handled in the last hour (unit `short`)

```promql
sum by (instance, command) (increase(command_handler_metrics_command_received_count[1h]) - increase(command_handler_metrics_invocation_count[1h]))
```

* Queued tasks per command (unit `short`)

```promql
max by (instance, command) (command_handler_metrics_queue_waiting_task_count)
```

* Handler thread pool use (unit `percentunit`)

```promql
max by (instance, command) (command_handler_metrics_thread_pool_active_pool_size) / max by (instance, command) (command_handler_metrics_thread_pool_max_pool_size)
```

# See also
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [DataNode request dispatcher](hdds_dispatcher.md) - related group
* [DataNode block deletion](../topics/datanode-block-deletion.md) - topic
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [CommandHandlerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/CommandHandlerMetrics.java)
* [CloseContainerCommandHandler.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/CloseContainerCommandHandler.java)
* [CommandDispatcher.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/CommandDispatcher.java)
