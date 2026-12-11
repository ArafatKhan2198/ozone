---
type: Ozone Monitoring Topic
title: SCM block allocation and deletion
description: allocateBlock latency and failures, block deletion transactions, ACKs and pending deletes, reported by SCM, with the OM and DataNode side of the same work.
tags:
- scm
- block
- allocation
- deletion
- latency
x-ozone-aliases:
- allocateBlock
- block allocation
- slow writes
- block deletion
- pending deletes
- delete backlog
- deleted block log
- deletion transactions
- space not reclaimed
- delete ACK
x-ozone-groups:
  primary:
  - scm_block
  - scm_performance
  secondary:
  - block_deleting
  - om_metrics
x-ozone-not:
- term: sum of the pending-deletion gauges across SCMs
  why: only the leader runs the service
  instead: max across SCMs
- term: scm_block_location_protocol_time as latency
  why: it is a sum of milliseconds per type
  instead: rate(time) / rate(counter) by type
- term: scm_performance_metrics_allocate_block_failure_latency_ns as exceptions only
  why: short allocations that return fewer blocks than requested count as failures
  instead: read as calls that did not fully succeed
- term: avg_time of one SCM as the cluster average
  why: avg_time keeps its last value while idle and followers serve no calls
  instead: weight by rate(num_ops), or chart per SCM
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How slow is block allocation, and how often does it fail?
* How many delete transactions and blocks are waiting in SCM?
* Are delete commands reaching datanodes and being acknowledged?
* Is deleted data (blocks) being reclaimed on datanodes?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| allocateBlock latency, rate | `scm_performance_metrics_allocate_block_success_latency_ns_avg_time`, `_num_ops`; `..._failure_latency_ns_*` | [SCM block allocation and key delete latency](../metrics/scm_performance.md) | `max by (instance)`; `rate(num_ops)`, `ns` |
| deleteKeyBlocks | `scm_performance_metrics_delete_key_success`, `_delete_key_blocks_success`, `_delete_key_blocks_failure` | [SCM block allocation and key delete latency](../metrics/scm_performance.md) | `sum(rate(...[5m]))` |
| RPC by type | `scm_block_location_protocol_counter`, `_time` | [SCM block deletion and block RPC](../metrics/scm_block.md) | `sum by (type) (rate(...))` |
| Pending delete transactions, blocks, bytes | `scm_block_deleting_service_num_block_deletion_transactions`, `_num_block_of_all_deletion_transactions`, `_replicated_block_size_of_all_deletion_transactions` | [SCM block deletion and block RPC](../metrics/scm_block.md) | `max(...)` |
| Delete commands and ACKs | `scm_block_deleting_service_num_block_deletion_command_sent`, `_command_success`, `_command_failure` | [SCM block deletion and block RPC](../metrics/scm_block.md) | `max(rate(...[5m]))` |
| Transactions created, completed | `scm_block_deleting_service_num_block_deletion_transaction_created`, `_transaction_completed` | [SCM block deletion and block RPC](../metrics/scm_block.md) | `max(increase(...[1h]))` |
| Datanode-side deletion | `block_deleting_service_metrics_success_count`, `_total_pending_block_count` | [DataNode block deletion](../metrics/block_deleting.md) | `sum(rate())`; pending per instance |
| OM side: key deletes, allocations | `om_metrics_num_key_deletes`, `om_metrics_num_block_allocations`, `_num_block_allocation_fails` | [OM request counters](../metrics/om_metrics.md) | `max(rate(...))`, not sum |

# Panels to build
* allocateBlock latency per SCM (timeseries, `ns`) and calls per second (`ops`).
* Pending delete transactions and blocks (timeseries, `short`).
* Delete commands sent, success, failure per second (timeseries, `ops`).

# Examples
* allocateBlock success latency per SCM
```promql
max by (instance) (scm_performance_metrics_allocate_block_success_latency_ns_avg_time)
```
* allocateBlock calls per second per SCM
```promql
sum by (instance) (rate(scm_performance_metrics_allocate_block_success_latency_ns_num_ops[1m]))
```
* Pending delete transactions
```promql
max(scm_block_deleting_service_num_block_deletion_transactions)
```
* Delete commands acknowledged successfully per second
```promql
max(rate(scm_block_deleting_service_num_block_deletion_command_success[5m]))
```
* SCM block RPC per second by type
```promql
sum by (type) (rate(scm_block_location_protocol_counter[1m]))
```
* OM key deletes per second
```promql
max(rate(om_metrics_num_key_deletes[1m]))
```

# Watch out
* `scm_block_deleting_service_num_block_added_for_deletion_to_dn` is typed gauge but only grows: use `rate()`.
* On datanodes `processed_transaction_fail_count` and `total_*_chosen_count` are gauges that only grow: use `increase()`.
* Idle clusters show flat zeros and a stale `avg_time`.

# See also
* [SCM containers and Replication Manager](scm-containers-replication-manager.md) - container state affecting deletion
* [OM request rates and latency](om-request-rates-latency.md) - key delete rate at the OM
