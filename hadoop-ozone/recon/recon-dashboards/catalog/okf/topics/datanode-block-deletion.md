---
type: Ozone Monitoring Topic
title: DataNode block deletion
description: Delete transactions received from SCM, blocks pending and deleted, and bytes reclaimed on DataNodes; reported by each DataNode.
tags:
- datanode
- deletion
- blocks
- space
- backlog
x-ozone-aliases:
- block deletion
- delete blocks
- pending delete
- delete backlog
- space reclaim
- deleted blocks
- delete transactions
- not freeing space
- deletion stuck
- delete failures
x-ozone-groups:
  primary:
  - block_deleting
  secondary:
  - command_handler
  - deleting_service
x-ozone-not:
- term: rate() on received_block_count, marked_block_count, total_*_chosen_count or processed_transaction_fail_count
  why: they are declared as gauges but only grow since start
  instead: increase() over the range
- term: failure_count as the number of failed blocks
  why: it counts failed deletion task runs, one per container task
  instead: use it as a trend next to success_count
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many blocks are waiting to be deleted on each DataNode?
* How fast are blocks deleted and space reclaimed?
* Are delete transactions arriving from SCM, being retried or failing?
* Is the delete blocks command queue backed up on a DataNode?
* Why is space not freed after deleting keys?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Blocks marked but not yet deleted | `block_deleting_service_metrics_total_pending_block_count` | [DataNode block deletion](../metrics/block_deleting.md) | as is, `sum` for the cluster |
| Bytes pending deletion | `block_deleting_service_metrics_total_pending_block_bytes` | [DataNode block deletion](../metrics/block_deleting.md) | as is, `bytes` |
| Blocks deleted, bytes freed | `block_deleting_service_metrics_success_count`, `block_deleting_service_metrics_success_bytes` | [DataNode block deletion](../metrics/block_deleting.md) | `rate` per DataNode, `ops`, `Bps` |
| Deletion task failures | `block_deleting_service_metrics_failure_count` | [DataNode block deletion](../metrics/block_deleting.md) | `increase(...[1h])` |
| Transactions received from SCM, retries | `block_deleting_service_metrics_received_transaction_count`, `block_deleting_service_metrics_received_retry_transaction_count` | [DataNode block deletion](../metrics/block_deleting.md) | `increase`; retry share = ratio |
| Transactions processed, failed | `block_deleting_service_metrics_processed_transaction_success_count`, `block_deleting_service_metrics_processed_transaction_fail_count` | [DataNode block deletion](../metrics/block_deleting.md) | `increase` (fail count is a cumulative gauge) |
| Delete blocks commands waiting | `command_handler_metrics_queue_waiting_task_count{command="deleteBlocksCommand"}` | [DataNode SCM command handlers](../metrics/command_handler.md) | `max by (instance)`, as is |
| OM side: keys purged | `deleting_service_metrics_num_keys_purged` | [OM key and directory deletion](../metrics/deleting_service.md) | `max(rate(...))` across OMs, never `sum` |

# Panels to build
* Pending blocks per DataNode (`short`); blocks deleted and bytes freed per second (`ops`, `Bps`).
* Received, retried and failed delete transactions per hour; delete blocks queue (`short`).

# Examples
* Pending delete backlog per DataNode, blocks
```promql
max by (instance) (block_deleting_service_metrics_total_pending_block_count)
```
* Space freed per second
```promql
sum by (instance) (rate(block_deleting_service_metrics_success_bytes[5m]))
```
* Failed delete transactions in the last hour
```promql
sum by (instance) (increase(block_deleting_service_metrics_processed_transaction_fail_count[1h]))
```
* Delete blocks commands waiting for a handler
```promql
max by (instance) (command_handler_metrics_queue_waiting_task_count{command="deleteBlocksCommand"})
```
* OM keys purged per second (applied on every OM, so `max`)
```promql
max(rate(deleting_service_metrics_num_keys_purged[5m]))
```

# Watch out
* Two stages: the handler marks blocks on SCM command; later the background service deletes data and frees space. `total_pending_*` are overwritten at each service run, so they are stale between runs.
* Flat counters and zero pending blocks on an idle cluster are normal.
* Pending delete transactions on the SCM side are in SCM block deletion, not here. `deleting_service` is the OM key and directory purge.

# See also
* [SCM block deletion and block RPC](../metrics/scm_block.md) - SCM transactions and commands sent to DataNodes
* [DataNode command and report queues](../metrics/datanode_queue.md) - delete_blocks queue per DataNode
* [DataNode volumes and disks](datanode-volumes-disks.md) - disk space that deletion frees
