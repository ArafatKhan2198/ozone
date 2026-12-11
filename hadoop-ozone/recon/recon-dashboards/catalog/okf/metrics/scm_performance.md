---
type: Ozone Metric Group
title: SCM block allocation and key delete latency
description: Latency of allocateBlock and deleteKeyBlocks on SCM, with counts of keys and blocks deleted and failed, plus SCM HA transaction buffer flush time.
tags:
- scm
- latency
- block
- allocation
- delete
x-ozone-group: scm_performance
x-ozone-services:
- scm
x-ozone-prefixes:
- scm_performance_metrics_
x-ozone-aliases:
- allocate block latency
- allocateBlock
- deleteKeyBlocks
- delete key latency
- block allocation slow
- SCM write latency
- transaction buffer flush
- SCM HA flush
- SCMPerformanceMetrics
x-ozone-metrics: 9
x-ozone-review:
  reviewed: 9
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: allocate_block_failure_latency_ns as exceptions only
  why: short allocations that return fewer blocks than requested are counted as failures too
  instead: read it as calls that did not fully succeed
- term: avg_time of one SCM as the cluster average
  why: avg_time keeps its last value while idle and follower SCMs serve no calls
  instead: weight by rate(num_ops), or chart the leader
x-ozone-prefer:
- For RPC counts by message type use scm_block; this group is latency and delete totals.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SCMPerformanceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/metrics/SCMPerformanceMetrics.java
  title: SCMPerformanceMetrics.java
---

# Overview

SCMPerformanceMetrics is updated by the SCM block protocol server (SCMBlockProtocolServer) for each allocateBlock call and
each deleteKeyBlocks batch, with separate success and failure latency stats in nanoseconds. The delete key counters add
the batch size, not 1, and the block counters sum the blocks in those keys. flush_transaction_buffer_latency_ns times
each flush of the SCM HA transaction buffer to the DB and is an extended stat. In HA only the SCM leader serves allocateBlock and
deleteKeyBlocks.

# Use for
* Block allocation latency and rate seen by OM
* Key delete batch latency and failures
* Keys and blocks deleted per second
* SCM HA transaction buffer flush time

# Watch out
* Not: allocate_block_failure_latency_ns as exceptions only. Why: short allocations that return fewer blocks than requested are counted as failures too. Instead: read it as calls that did not fully succeed.
* Not: avg_time of one SCM as the cluster average. Why: avg_time keeps its last value while idle and follower SCMs serve no calls. Instead: weight by rate(num_ops), or chart the leader.
* Prefer: For RPC counts by message type use scm_block; this group is latency and delete totals.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_performance_metrics_allocate_block_failure_latency_ns` | rate | ns | avg_time, num_ops | Duration of allocateBlock calls that failed, in ns, one sample per call. Includes calls that threw and calls that returned fewer blocks than requested. | Latency samples in nanoseconds. Weight avg_time by rate(num_ops) to combine SCMs; never rate() avg_time. Per-SCM; in HA only the leader serves these calls. | reviewed | SCMPerformanceMetrics.java:104 |
| `scm_performance_metrics_allocate_block_success_latency_ns` | rate | ns | avg_time, num_ops | Duration of successful allocateBlock calls, in ns, one sample per call. | Latency samples in nanoseconds. Weight avg_time by rate(num_ops) to combine SCMs; never rate() avg_time. Per-SCM; in HA only the leader serves these calls. | reviewed | SCMPerformanceMetrics.java:100 |
| `scm_performance_metrics_delete_key_blocks_failure` | counter | count | - | Blocks in keys whose delete failed (sum over key delete cycles). | Counter since start. Use rate() or increase(). | reviewed | SCMPerformanceMetrics.java:123 |
| `scm_performance_metrics_delete_key_blocks_success` | counter | count | - | Blocks in keys that were deleted successfully (sum over key delete cycles). | Counter since start. Use rate() or increase(). | reviewed | SCMPerformanceMetrics.java:119 |
| `scm_performance_metrics_delete_key_failure` | counter | count | - | Keys in failed deleteKeyBlocks batches (incremented by batch size). | Counter since start. Use rate() or increase(). | reviewed | SCMPerformanceMetrics.java:114 |
| `scm_performance_metrics_delete_key_failure_latency_ns` | rate | ns | avg_time, num_ops | Duration of failed deleteKeyBlocks batches, in ns. One sample per batch. | Latency samples in nanoseconds. Weight avg_time by rate(num_ops) to combine SCMs; never rate() avg_time. Per-SCM; in HA only the leader serves these calls. | reviewed | SCMPerformanceMetrics.java:113 |
| `scm_performance_metrics_delete_key_success` | counter | count | - | Keys in successful deleteKeyBlocks batches (incremented by batch size, not by 1). | Counter since start. Use rate() or increase(). | reviewed | SCMPerformanceMetrics.java:109 |
| `scm_performance_metrics_delete_key_success_latency_ns` | rate | ns | avg_time, num_ops | Duration of successful deleteKeyBlocks batches, in ns. One sample per batch (the keys counter adds the batch size). | Latency samples in nanoseconds. Weight avg_time by rate(num_ops) to combine SCMs; never rate() avg_time. Per-SCM; in HA only the leader serves these calls. | reviewed | SCMPerformanceMetrics.java:108 |
| `scm_performance_metrics_flush_transaction_buffer_latency_ns` | rate | ns | avg_time, i_max_time, i_min_time, i_num_ops, max_time, min_time, num_ops, stdev_time | Duration of flushing the SCM HA transaction buffer to the DB, in ns, one sample per flush. Extended stat, so min/max since start and stdev are also present. | Latency samples in ns. Use num_ops with rate(); weight avg_time by rate(num_ops); never rate() avg_time or the i_/min/max gauges. | reviewed | SCMPerformanceMetrics.java:67 |

# Examples

* Successful allocateBlock calls per second (unit `ops`)

```promql
sum(rate(scm_performance_metrics_allocate_block_success_latency_ns_num_ops[1m]))
```

* allocateBlock average latency, weighted (unit `ns`)

```promql
sum(rate(scm_performance_metrics_allocate_block_success_latency_ns_num_ops[1m]) * scm_performance_metrics_allocate_block_success_latency_ns_avg_time) / sum(rate(scm_performance_metrics_allocate_block_success_latency_ns_num_ops[1m]))
```

* Keys deleted per second (unit `ops`)

```promql
sum(rate(scm_performance_metrics_delete_key_success[1m]))
```

* Transaction buffer flush latency per SCM (unit `ns`)

```promql
max by (instance) (scm_performance_metrics_flush_transaction_buffer_latency_ns_avg_time)
```

# See also
* [SCM block deletion and block RPC](scm_block.md) - related group
* [SCM HA leader state](scmha_metrics.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [SCM block allocation and deletion](../topics/scm-block-allocation-deletion.md) - topic

# Sources

* [SCMPerformanceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/metrics/SCMPerformanceMetrics.java)
