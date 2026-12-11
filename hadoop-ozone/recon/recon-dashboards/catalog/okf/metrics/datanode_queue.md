---
type: Ozone Metric Group
title: DataNode command and report queues
description: Backlog gauges on each DataNode for SCM commands waiting or running (per command type) and for container actions, incremental reports and pipeline actions waiting to be sent to SCM and Recon.
tags:
- datanode
- queue
- backlog
- commands
- heartbeat
x-ozone-group: datanode_queue
x-ozone-services:
- datanode
x-ozone-prefixes:
- datanode_queue_metrics_
x-ozone-aliases:
- command queue
- SCM command backlog
- delete blocks queue
- heartbeat report queue
- StateContext queue
- command dispatcher queue
- container action queue
- incremental report queue
- pending SCM commands
- datanode backlog
x-ozone-metrics: 40
x-ozone-review:
  reviewed: 40
  low_confidence: 0
  unresolved: 0
  never_update: 6
x-ozone-not:
- term: chart the dispatcher gauges of finalize_new_datanode_version, finalize_new_layout_version, refresh_volume_usage_info, reregister, set_node_operational_state or unknown_scm_command
  why: the handler reports a constant 0
  instead: the state_context queue of the same command type
- term: read delete_blocks queue size as number of blocks
  why: it counts command batches, one entry per SCM command
  instead: block_deleting for blocks processed
- term: rate() on any key of this group
  why: all are gauges
  instead: plot as is, max by (instance)
x-ozone-prefer:
- For handler thread pool size, handler run time and invocation counts use command_handler.
- For replication task queues on the DataNode use replication_supervisor; the replicate and reconstruct sizes here are the same tasks counted per command type.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: DatanodeQueueMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/DatanodeQueueMetrics.java
  title: DatanodeQueueMetrics.java
---

# Overview

DatanodeQueueMetrics (container-service, StateContext and CommandDispatcher) exports queue sizes on every DataNode as gauges. state_context_command_queue_<type>_size counts SCM commands received but not yet handed to the dispatcher. command_dispatcher_command_queue_<type>_size counts commands inside the handler (queued, and for some types running); each type counts its own way, see the meaning in the table. container_action_queue_<endpoint>_size, incremental_report_queue_<endpoint>_size and pipeline_action_queue_<endpoint>_size count container actions, incremental reports and pipeline actions waiting for the next heartbeat to one endpoint, where the endpoint part is the SCM or Recon host name (for example scm1, recon). All values are point-in-time gauges.

# Use for
* Are SCM commands piling up on a DataNode, and which command type
* Is a DataNode failing to send reports to SCM or Recon
* Delete blocks, replicate container and close container backlog per DataNode
* Compare waiting-for-dispatch against waiting-in-handler

# Watch out
* Not: chart the dispatcher gauges of finalize_new_datanode_version, finalize_new_layout_version, refresh_volume_usage_info, reregister, set_node_operational_state or unknown_scm_command. Why: the handler reports a constant 0. Instead: the state_context queue of the same command type.
* Not: read delete_blocks queue size as number of blocks. Why: it counts command batches, one entry per SCM command. Instead: block_deleting for blocks processed.
* Not: rate() on any key of this group. Why: all are gauges. Instead: plot as is, max by (instance).
* Prefer: For handler thread pool size, handler run time and invocation counts use command_handler.
* Prefer: For replication task queues on the DataNode use replication_supervisor; the replicate and reconstruct sizes here are the same tasks counted per command type.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `datanode_queue_metrics_command_dispatcher_command_queue_close_container_command_size` | gauge | count | - | Number of SCM close_container_command commands accepted by the datanode handler and not yet finished (waiting plus running). Gauge from handler queuedCount. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_close_pipeline_command_size` | gauge | count | - | Number of SCM close_pipeline_command commands accepted by the datanode handler and not yet finished (waiting plus running). Gauge from handler queuedCount. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_create_pipeline_command_size` | gauge | count | - | Number of SCM create_pipeline_command commands accepted by the datanode handler and not yet finished (waiting plus running). Gauge from handler queuedCount. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_delete_blocks_command_size` | gauge | count | - | Number of delete_blocks command batches waiting in the DeleteBlocksCommandHandler queue (one entry per SCM command, not per block). Gauge. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_delete_container_command_size` | gauge | count | - | Number of delete_container commands waiting in the handler executor queue; commands already running are not counted. Gauge. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_finalize_new_datanode_version_command_size` | gauge | count | - | Always 0. Dispatcher gauge for finalize_new_datanode_version_command, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_finalize_new_layout_version_command_size` | gauge | count | - | Always 0. Dispatcher gauge for finalize_new_layout_version_command, but no handler is registered for this type, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_reconcile_container_command_size` | gauge | count | - | Number of reconcile_container_command tasks queued in the shared ReplicationSupervisor for this task type (not yet running). Gauge. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_reconstruct_ec_containers_command_size` | gauge | count | - | Number of reconstruct_ec_containers_command tasks queued in the shared ReplicationSupervisor for this task type (not yet running). Gauge. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_refresh_volume_usage_info_size` | gauge | count | - | Always 0. Dispatcher gauge for refresh_volume_usage_info, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_replicate_container_command_size` | gauge | count | - | Number of replicate_container_command tasks queued in the shared ReplicationSupervisor for this task type (not yet running). Gauge. | Plot as is per datanode; use max or sum across datanodes for backlog. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_reregister_command_size` | gauge | count | - | Always 0. Dispatcher gauge for reregister_command, but no handler is registered for this type, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_set_node_operational_state_command_size` | gauge | count | - | Always 0. Dispatcher gauge for set_node_operational_state_command, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_command_dispatcher_command_queue_unknown_scm_command_size` | gauge | count | - | Always 0. Dispatcher gauge for unknown_scm_command, but no handler is registered for this type, so it never reports a backlog. | Do not chart; the value is constant 0. Use the state_context counterpart for this command type. | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_container_action_queue_recon_size` | gauge | count | - | Number of pending container actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (recon) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_container_action_queue_scm1_size` | gauge | count | - | Number of pending container actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm1) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_container_action_queue_scm2_size` | gauge | count | - | Number of pending container actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm2) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_container_action_queue_scm3_size` | gauge | count | - | Number of pending container actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm3) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_incremental_report_queue_recon_size` | gauge | count | - | Number of pending incremental reports queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (recon) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_incremental_report_queue_scm1_size` | gauge | count | - | Number of pending incremental reports queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm1) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_incremental_report_queue_scm2_size` | gauge | count | - | Number of pending incremental reports queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm2) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_incremental_report_queue_scm3_size` | gauge | count | - | Number of pending incremental reports queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm3) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_pipeline_action_queue_recon_size` | gauge | count | - | Number of pending pipeline actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (recon) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_pipeline_action_queue_scm1_size` | gauge | count | - | Number of pending pipeline actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm1) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_pipeline_action_queue_scm2_size` | gauge | count | - | Number of pending pipeline actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm2) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_pipeline_action_queue_scm3_size` | gauge | count | - | Number of pending pipeline actions queued in StateContext for one SCM or Recon endpoint to be sent in the next heartbeat. The endpoint part (scm3) comes from the endpoint host name, so it is per target, not a fixed role. | Plot as is per datanode and endpoint; a growing value means reports are not being sent to that endpoint. Use max across datanodes. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_close_container_command_size` | gauge | count | - | Number of SCM close_container_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_close_pipeline_command_size` | gauge | count | - | Number of SCM close_pipeline_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_create_pipeline_command_size` | gauge | count | - | Number of SCM create_pipeline_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_delete_blocks_command_size` | gauge | count | - | Number of SCM delete_blocks_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_delete_container_command_size` | gauge | count | - | Number of SCM delete_container_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_finalize_new_datanode_version_command_size` | gauge | count | - | Number of SCM finalize_new_datanode_version_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_finalize_new_layout_version_command_size` | gauge | count | - | Number of SCM finalize_new_layout_version_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_reconcile_container_command_size` | gauge | count | - | Number of SCM reconcile_container_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_reconstruct_ec_containers_command_size` | gauge | count | - | Number of SCM reconstruct_ec_containers_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_refresh_volume_usage_info_size` | gauge | count | - | Number of SCM refresh_volume_usage_info RefreshVolumeUsageInfo commands waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_replicate_container_command_size` | gauge | count | - | Number of SCM replicate_container_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_reregister_command_size` | gauge | count | - | Number of SCM reregister_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_set_node_operational_state_command_size` | gauge | count | - | Number of SCM set_node_operational_state_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |
| `datanode_queue_metrics_state_context_command_queue_unknown_scm_command_size` | gauge | count | - | Number of SCM unknown_scm_command entries waiting in the datanode StateContext command queue, not yet handed to the command dispatcher. Gauge read at each snapshot by counting queued commands of this type. | Plot as is per datanode; use max or sum across datanodes for backlog. A value that stays above 0 means commands are not being picked up. Do not rate(). | reviewed | DatanodeQueueMetrics.java:196 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `datanode_queue_metrics_command_dispatcher_command_queue_finalize_new_datanode_version_command_size` | Always 0. Dispatcher gauge for finalize_new_datanode_version_command, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. |
| `datanode_queue_metrics_command_dispatcher_command_queue_finalize_new_layout_version_command_size` | Always 0. Dispatcher gauge for finalize_new_layout_version_command, but no handler is registered for this type, so it never reports a backlog. |
| `datanode_queue_metrics_command_dispatcher_command_queue_refresh_volume_usage_info_size` | Always 0. Dispatcher gauge for refresh_volume_usage_info, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. |
| `datanode_queue_metrics_command_dispatcher_command_queue_reregister_command_size` | Always 0. Dispatcher gauge for reregister_command, but no handler is registered for this type, so it never reports a backlog. |
| `datanode_queue_metrics_command_dispatcher_command_queue_set_node_operational_state_command_size` | Always 0. Dispatcher gauge for set_node_operational_state_command, but the handler getQueuedCount() returns constant 0, so it never reports a backlog. |
| `datanode_queue_metrics_command_dispatcher_command_queue_unknown_scm_command_size` | Always 0. Dispatcher gauge for unknown_scm_command, but no handler is registered for this type, so it never reports a backlog. |

# Examples

* Delete blocks command batches waiting in the handler, per DataNode (unit `short`)

```promql
max by (instance) (datanode_queue_metrics_command_dispatcher_command_queue_delete_blocks_command_size)
```

* Close container commands waiting for dispatch, per DataNode (unit `short`)

```promql
max by (instance) (datanode_queue_metrics_state_context_command_queue_close_container_command_size)
```

* Container actions waiting to be sent to Recon, per DataNode (unit `short`)

```promql
max by (instance) (datanode_queue_metrics_container_action_queue_recon_size)
```

* Replicate container tasks queued per DataNode (unit `short`)

```promql
max by (instance) (datanode_queue_metrics_command_dispatcher_command_queue_replicate_container_command_size)
```

# See also
* [DataNode SCM command handlers](command_handler.md) - related group
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [DataNode block deletion](block_deleting.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group

# Sources

* [DatanodeQueueMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/DatanodeQueueMetrics.java)
