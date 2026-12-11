---
type: Ozone Monitoring Topic
title: DataNode read path
description: Read throughput, latency and short-circuit (local domain socket) versus gRPC share of GetBlock and ReadChunk on DataNodes; reported by each DataNode.
tags:
- datanode
- read
- latency
- short-circuit
- throughput
x-ozone-aliases:
- read
- GetBlock
- ReadChunk
- short-circuit
- local read
- domain socket
- gRPC read
- slow reads
- read latency
- HDDS-18024
x-ozone-groups:
  primary:
  - storage_container
  secondary:
  - csm_metrics
  - container_client
  - volume_io
x-ozone-not:
- term: bytes_get_block or local_bytes_get_block as read throughput
  why: they count the serialized block metadata, not data
  instead: bytes_read_chunk, bytes_read_block, volume_io_stats_read_bytes
- term: csm_metrics read_*_ms, get_*_ms or container_client get_block_latency / read_chunk_latency
  why: read commands bypass applyTransaction; client read quantiles are never fed
  instead: storage_container latency_ns_get_block, latency_ns_read_chunk
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many GetBlock reads are served by short-circuit and how many by gRPC, per DataNode?
* What share of reads is short-circuit over the dashboard time range?
* How fast are GetBlock and ReadChunk, and how long do short-circuit requests wait in the queue?
* Read throughput and IOPS per DataNode and per disk.

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Short-circuit GetBlock per second | `storage_container_metrics_num_local_get_block` | [Container ops](../metrics/storage_container.md) | `sum by (instance) (rate(..[1m]))` |
| All GetBlock per second (subset parent) | `storage_container_metrics_num_get_block` | [Container ops](../metrics/storage_container.md) | gRPC = this minus `num_local_get_block` |
| GetBlock handler latency (gRPC and short-circuit together) | `storage_container_metrics_latency_ns_get_block_avg_time` | [Container ops](../metrics/storage_container.md) | as is, `ns`, `max by (instance)` |
| Short-circuit GetBlock total time | `storage_container_metrics_local_latency_ns_get_block_avg_time` | [Container ops](../metrics/storage_container.md) | as is, `ns`, `max by (instance)` |
| Short-circuit queue wait | `storage_container_metrics_local_in_queue_latency_ns_get_block_avg_time` | [Container ops](../metrics/storage_container.md) | as is, `ns` |
| ReadChunk rate, bytes, latency (gRPC plus internal Ratis reads) | `storage_container_metrics_num_read_chunk`, `storage_container_metrics_bytes_read_chunk`, `storage_container_metrics_latency_ns_read_chunk_avg_time` | [Container ops](../metrics/storage_container.md) | rate; `Bps`; as is, `ns`. Internal part: `num_read_state_machine`, `bytes_read_state_machine` |
| Streaming ReadBlock rate, bytes, latency | `storage_container_metrics_num_read_block`, `storage_container_metrics_bytes_read_block`, `storage_container_metrics_latency_ns_read_block_avg_time` | [Container ops](../metrics/storage_container.md) | rate; `Bps`; as is, `ms` (not ns) |
| Raft log data reads (internal) | `csm_metrics_num_read_state_machine_ops` | [Ratis state machine](../metrics/csm_metrics.md) | rate; not client reads |
| Disk read throughput, IOPS, latency | `volume_io_stats_read_bytes`, `volume_io_stats_read_op_count`, `volume_io_stats_read_time_avg_time` | [Disk IO](../metrics/volume_io.md) | rate per `storagedirectory`; avg_time as is, `ms` |
| Client-side read latency | `container_client_metrics_read_chunk_latency` | [Client write](../metrics/container_client.md) | never fed; do not chart |

# Panels to build
* GetBlock per second, short-circuit vs gRPC, per DataNode (`ops`); short-circuit share over the range (stat, `percentunit`).
* GetBlock handler and short-circuit latency (`ns`); ReadChunk and ReadBlock rate and bytes; disk read bytes (`Bps`).

# Examples
* Short-circuit GetBlock per second
```promql
sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m]))
```
* gRPC GetBlock per second (total minus short-circuit)
```promql
sum by (instance) (rate(storage_container_metrics_num_get_block[1m])) - sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m]))
```
* Short-circuit share over the range; in Grafana replace `1h` with `$__range`
```promql
sum(increase(storage_container_metrics_num_local_get_block[1h])) / clamp_min(sum(increase(storage_container_metrics_num_get_block[1h])), 1)
```
* Short-circuit GetBlock time from receive to response sent, per DataNode, `ns`
```promql
max by (instance) (storage_container_metrics_local_latency_ns_get_block_avg_time)
```

# Watch out
* Short-circuit serves GetBlock (and Echo) only: the client reads the block file itself through the descriptor the DataNode hands over. Those data bytes appear in no DataNode metric (`num_read_chunk`, `bytes_read_chunk`, `volume_io_stats_read_bytes` do not include them).
* `latency_ns_get_block` times the handler for every GetBlock (gRPC and short-circuit); `local_latency_ns_get_block` times one short-circuit request from receive to response sent, including queue wait. Different spans: do not subtract them.
* `num_local_get_block` is a subset of `num_get_block`; never add them.
* `latency_ns_read_block` is in `ms` despite its name.
* `avg_time` keeps its last value when idle; a share of 0 without short-circuit enabled is expected.

# See also
* [DataNode request dispatcher](../metrics/hdds_dispatcher.md) - dispatcher view of the same commands
* [DataNode write path](datanode-write-path.md) - the write counterpart
