---
type: Ozone Metric Group
title: DataNode block deletion
description: DataNode side of block deletion, delete block transactions received from SCM, blocks marked, blocks and bytes actually deleted, pending backlog and failures.
tags:
- datanode
- deletion
- blocks
- space-reclaim
x-ozone-group: block_deleting
x-ozone-services:
- datanode
x-ozone-prefixes:
- block_deleting_service_
x-ozone-aliases:
- block deletion
- delete blocks
- deleted blocks
- pending deletion
- delete transaction
- space reclaim
- garbage collection
- block deleting service
- delete backlog
- DeleteBlocksCommand
x-ozone-metrics: 16
x-ozone-review:
  reviewed: 16
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() of marked_block_count, received_block_count, total_*_chosen_count or processed_transaction_fail_count as a rate type
  why: they are exposed as gauges that only grow since start
  instead: increase() or delta() over a range
- term: failure_count as failed blocks
  why: it counts failed deletion task runs for a whole container
  instead: compare with success_count only as a trend
x-ozone-prefer:
- For OM key and directory purge use deleting_service; for SCM delete transactions, commands to DataNodes and ACKs use scm_block; this group is measured on the DataNode.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: BlockDeletingServiceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/BlockDeletingServiceMetrics.java
  title: BlockDeletingServiceMetrics.java
- id: DeleteBlocksCommandHandler
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/DeleteBlocksCommandHandler.java
  title: DeleteBlocksCommandHandler.java
- id: BlockDeletingService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/BlockDeletingService.java
  title: BlockDeletingService.java
- id: BlockDeletingTask
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/statemachine/background/BlockDeletingTask.java
  title: BlockDeletingTask.java
- id: BlockDeletingTask-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/statemachine/background/BlockDeletingTask.java
  title: BlockDeletingTask.java
- id: DeleteBlocksCommandHandler-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/DeleteBlocksCommandHandler.java
  title: DeleteBlocksCommandHandler.java
---

# Overview

BlockDeletingServiceMetrics is updated on each DataNode by DeleteBlocksCommandHandler (received_*, marked_block_count, processed_transaction_*, out_of_order, lock timeouts) and by BlockDeletingService and BlockDeletingTask (total_*_chosen, success_count, success_bytes, failure_count, pending block count and bytes). Deletion has two stages. SCM sends delete transactions and the handler marks blocks as deleted in the container DB. Later the background service physically removes the data and releases bytes. Several counters are declared as gauges but only grow since start, so use increase(). failure_count is per failed container task, not per block. The total_pending_* values are overwritten at each service run.

# Use for
* Blocks and bytes physically deleted per DataNode
* Delete transactions received from SCM versus processed, failed and retried
* Pending delete backlog (blocks and bytes) per DataNode
* Deletion failures and lock timeouts

# Watch out
* Not: rate() of marked_block_count, received_block_count, total_*_chosen_count or processed_transaction_fail_count as a rate type. Why: they are exposed as gauges that only grow since start. Instead: increase() or delta() over a range.
* Not: failure_count as failed blocks. Why: it counts failed deletion task runs for a whole container. Instead: compare with success_count only as a trend.
* Prefer: For OM key and directory purge use deleting_service; for SCM delete transactions, commands to DataNodes and ACKs use scm_block; this group is measured on the DataNode.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `block_deleting_service_metrics_failure_count` | counter | count | - | Datanode-side count of block deletion failures. Incremented once per failed deletion task run in BlockDeletingTask (the whole container task, not per block). | rate() or increase() per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:46 |
| `block_deleting_service_metrics_marked_block_count` | gauge | count | - | Number of blocks marked for deletion in the container DB when delete transactions from SCM are processed. Declared as a gauge but only ever incremented, so it is a running total since start. | Treat as a running total: use delta() or increase() over a range, not rate() on the gauge type warning-free. Per datanode; sum across nodes for a total. | reviewed | BlockDeletingServiceMetrics.java:70 |
| `block_deleting_service_metrics_out_of_order_delete_block_transaction_count` | counter | count | - | Delete block transactions received whose transaction ID was older than the one already recorded for the container, so they were treated as out of order. | increase() per datanode. Non-zero values are worth alerting on only if they keep growing. | reviewed | BlockDeletingServiceMetrics.java:49 |
| `block_deleting_service_metrics_processed_transaction_fail_count` | gauge | count | - | Delete block transactions that failed in the datanode handler. Declared as a gauge but only incremented, so it is a running total since start. | Treat as a running total: increase() or delta() over a range per datanode; sum across nodes. | reviewed | BlockDeletingServiceMetrics.java:85 |
| `block_deleting_service_metrics_processed_transaction_success_count` | counter | count | - | Delete block transactions the datanode handler processed successfully. | rate() or increase() per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:82 |
| `block_deleting_service_metrics_received_block_count` | gauge | count | - | Total blocks contained in the delete block transactions the datanode received from SCM. Declared as a gauge but only incremented, so it is a running total since start. | Treat as a running total: increase() or delta() over a range per datanode; sum across nodes. | reviewed | BlockDeletingServiceMetrics.java:67 |
| `block_deleting_service_metrics_received_container_count` | counter | count | - | Number of containers named in received delete block commands from SCM. | rate() or increase() per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:64 |
| `block_deleting_service_metrics_received_retry_transaction_count` | counter | count | - | Received delete block transactions that SCM marked as retries (resent after earlier attempts). Part of `block_deleting_service_metrics_received_transaction_count`. | rate() or increase() per datanode; divide by the received transaction rate to get the retry share. | reviewed | BlockDeletingServiceMetrics.java:61 |
| `block_deleting_service_metrics_received_transaction_count` | counter | count | - | Delete block transactions received from SCM by this datanode (counted as the number of per-container transactions in each command). | rate() or increase() per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:58 |
| `block_deleting_service_metrics_success_bytes` | counter | bytes | - | Bytes released by successfully deleted blocks on this datanode, as computed by BlockDeletingTask. | rate() for reclaim throughput per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:43 |
| `block_deleting_service_metrics_success_count` | counter | count | - | Number of blocks successfully deleted by the datanode block deleting service. | rate() or increase() per datanode; sum for cluster total. | reviewed | BlockDeletingServiceMetrics.java:40 |
| `block_deleting_service_metrics_total_block_chosen_count` | gauge | count | - | Blocks chosen for deletion by the background deleting service across its runs. Declared as a gauge but only incremented, so it is a running total since start. | Treat as a running total: increase() or delta() over a range per datanode; sum across nodes. | reviewed | BlockDeletingServiceMetrics.java:73 |
| `block_deleting_service_metrics_total_container_chosen_count` | gauge | count | - | Containers chosen for block deletion by the background deleting service across its runs. Declared as a gauge but only incremented, so it is a running total since start. | Treat as a running total: increase() or delta() over a range per datanode; sum across nodes. | reviewed | BlockDeletingServiceMetrics.java:76 |
| `block_deleting_service_metrics_total_lock_timeout_transaction_count` | gauge | count | - | Delete block transactions that failed because the container lock could not be taken in time. Declared as a gauge but only incremented, so it is a running total since start. | Treat as a running total: increase() or delta() over a range per datanode. | reviewed | BlockDeletingServiceMetrics.java:79 |
| `block_deleting_service_metrics_total_pending_block_bytes` | gauge | bytes | - | Bytes used by blocks that are marked for deletion but not yet deleted. Overwritten at each deleting service run. | Plot as is per datanode; sum across datanodes for the cluster backlog. Do not rate(). | reviewed | BlockDeletingServiceMetrics.java:55 |
| `block_deleting_service_metrics_total_pending_block_count` | gauge | count | - | Number of blocks marked for deletion but not yet deleted. Overwritten at each deleting service run. | Plot as is per datanode; sum across datanodes for the cluster backlog. Do not rate(). | reviewed | BlockDeletingServiceMetrics.java:52 |

# Examples

* Blocks deleted per second per DataNode (unit `ops`)

```promql
sum by (instance) (rate(block_deleting_service_metrics_success_count[5m]))
```

* Space reclaimed per second (unit `Bps`)

```promql
sum(rate(block_deleting_service_metrics_success_bytes[5m]))
```

* Pending delete backlog, blocks (cluster) (unit `short`)

```promql
sum(block_deleting_service_metrics_total_pending_block_count)
```

* Failed delete transactions per window (unit `short`)

```promql
sum(increase(block_deleting_service_metrics_processed_transaction_fail_count[10m]))
```

# See also
* [OM key and directory deletion](deleting_service.md) - related group
* [SCM block deletion and block RPC](scm_block.md) - related group
* [DataNode SCM command handlers](command_handler.md) - related group
* [DataNode command and report queues](datanode_queue.md) - related group
* [DataNode block deletion](../topics/datanode-block-deletion.md) - topic
* [OM key deletion and lifecycle](../topics/om-key-deletion-lifecycle.md) - topic
* [SCM block allocation and deletion](../topics/scm-block-allocation-deletion.md) - topic

# Sources

* [BlockDeletingServiceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/BlockDeletingServiceMetrics.java)
* [DeleteBlocksCommandHandler.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/DeleteBlocksCommandHandler.java)
* [BlockDeletingService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/BlockDeletingService.java)
* [BlockDeletingTask.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/statemachine/background/BlockDeletingTask.java)
* [BlockDeletingTask.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/statemachine/background/BlockDeletingTask.java)
* [DeleteBlocksCommandHandler.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/statemachine/commandhandler/DeleteBlocksCommandHandler.java)
