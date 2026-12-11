---
type: Ozone Monitoring Topic
title: DataNode write path
description: WriteChunk and PutBlock throughput and latency on DataNodes, Ratis applyTransaction, and client write and hsync latency; reported by DataNodes and by the client process.
tags:
- datanode
- write
- latency
- ratis
- hsync
x-ozone-aliases:
- write
- WriteChunk
- PutBlock
- applyTransaction
- hsync
- slow writes
- write latency
- write throughput
- state machine
- write failures
x-ozone-groups:
  primary:
  - storage_container
  - csm_metrics
  secondary:
  - container_client
  - volume_io
x-ozone-not:
- term: bytes_put_block as write throughput
  why: it counts the serialized block metadata, not data
  instead: storage_container_metrics_bytes_write_chunk or csm_metrics_num_bytes_written_count
- term: latency_ns_write_chunk num_ops as the WriteChunk count
  why: it is sampled in both the Ratis write and commit stages
  instead: storage_container_metrics_num_write_chunk
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* WriteChunk and PutBlock per second and bytes written per DataNode.
* How long do WriteChunk and PutBlock take on the DataNode?
* How long does Ratis applyTransaction take, and is the apply queue backing up?
* Client hsync latency: the hsyncKey step, the DataNode hsync and the OM hsync call.

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| WriteChunk / PutBlock per second | `storage_container_metrics_num_write_chunk`, `storage_container_metrics_num_put_block` | [DataNode container operations](../metrics/storage_container.md) | `sum by (instance) (rate(...[1m]))` |
| Data bytes written | `storage_container_metrics_bytes_write_chunk` | [DataNode container operations](../metrics/storage_container.md) | rate, `Bps` |
| WriteChunk / PutBlock latency | `storage_container_metrics_latency_ns_write_chunk_avg_time`, `storage_container_metrics_latency_ns_put_block_avg_time` | [DataNode container operations](../metrics/storage_container.md) | as is, `ns`, `max by (instance)` |
| applyTransaction rate and failures | `csm_metrics_num_apply_transaction_ops`, `csm_metrics_num_apply_transaction_fails` | [DataNode Ratis state machine](../metrics/csm_metrics.md) | rate; `increase(...[5m])` |
| applyTransaction latency | `csm_metrics_apply_transaction_ns_avg_time` | [DataNode Ratis state machine](../metrics/csm_metrics.md) | as is, `ns`; weight by `_num_ops` across nodes |
| Apply backlog, write failures | `csm_metrics_pending_apply_transactions`, `csm_metrics_num_write_data_fails` | [DataNode Ratis state machine](../metrics/csm_metrics.md) | `max by (instance)`; `increase` |
| Client hsync latency (hsyncKey step, DataNode hsync, OM hsync; separate timers) | `container_client_metrics_hsync_latency60s99th_percentile_latency`, `container_client_metrics_dn_hsync_latency60s99th_percentile_latency`, `container_client_metrics_om_hsync_latency60s99th_percentile_latency` | [Ozone client write and hsync](../metrics/container_client.md) | per client, as is, `ns` |
| Disk write bytes and latency | `volume_io_stats_write_bytes`, `volume_io_stats_write_time_avg_time` | [DataNode disk read and write IO](../metrics/volume_io.md) | rate per `storagedirectory`; `ms` |

# Panels to build
* WriteChunk and PutBlock per second and bytes per second (`ops`, `Bps`); their latency per DataNode (`ns`).
* applyTransaction latency and pending transactions; hsync p99 per client: hsyncKey step, DataNode, OM (`ns`).

# Examples
* WriteChunk per second
```promql
sum by (instance) (rate(storage_container_metrics_num_write_chunk[1m]))
```
* applyTransaction latency weighted across DataNodes, `ns`
```promql
sum(rate(csm_metrics_apply_transaction_ns_num_ops[1m]) * csm_metrics_apply_transaction_ns_avg_time) / sum(rate(csm_metrics_apply_transaction_ns_num_ops[1m]))
```
* Transactions started but not applied, worst pipeline per DataNode
```promql
max by (instance) (csm_metrics_pending_apply_transactions)
```
* Write data failures in 5 minutes
```promql
sum by (instance) (increase(csm_metrics_num_write_data_fails[5m]))
```
* Client hsync p99 to the DataNode, 60s window, `ns`
```promql
max by (instance) (container_client_metrics_dn_hsync_latency60s99th_percentile_latency)
```

# Watch out
* `csm_metrics_*` series are per Raft group (pipeline) on each DataNode; per-command `_ms` latency is recorded on the pipeline leader only. `pending_apply_transactions` can drift upward; look for a steady rise.
* hsync percentile gauges are per client process: never average them. `hsync_*_ns` metrics count every flush, not only hsync.
* Idle cluster: counters flat, `avg_time` keeps its last value.

# See also
* [Ratis log write path](../metrics/ratis_log.md) and [DataNode Ratis pipelines](datanode-ratis-pipelines.md) - log append and sync behind each write
* [DataNode read path](datanode-read-path.md) - the read counterpart
