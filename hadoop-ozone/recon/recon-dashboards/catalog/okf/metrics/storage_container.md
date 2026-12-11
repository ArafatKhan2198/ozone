---
type: Ozone Metric Group
title: DataNode container operations
description: Per-operation counts, latency and bytes of container commands (GetBlock, WriteChunk, PutBlock, ReadBlock) on each DataNode, including short-circuit local reads versus gRPC reads.
tags:
- datanode
- read
- write
- latency
- short-circuit
x-ozone-group: storage_container
x-ozone-services:
- datanode
x-ozone-prefixes:
- storage_container_metrics_
x-ozone-aliases:
- GetBlock
- short-circuit
- local read
- domain socket
- gRPC read
- short-circuit read
- WriteChunk
- PutBlock
- ReadBlock
- container command latency
- DataNode IO ops
- operations per second
x-ozone-metrics: 116
x-ozone-review:
  reviewed: 116
  low_confidence: 0
  unresolved: 0
  never_update: 44
x-ozone-not:
- term: latency_ns_read_block as nanoseconds
  why: the name says ns but HddsDispatcher records ms for ReadBlock
  instead: read it as ms and do not compare it with other latency_ns_* stats
- term: bytes_get_block or bytes_put_block as data throughput
  why: they count the serialized metadata size, not block data
  instead: bytes_read_chunk and bytes_write_chunk
- term: latency_ns_write_chunk num_ops as the WriteChunk count
  why: it is sampled in both the Ratis write and commit stages and on closed-container writes
  instead: num_write_chunk
x-ozone-prefer:
- For the Ratis state machine (applyTransaction, Raft write path) use csm_metrics; this group is the dispatcher view of every command.
- For client-side write and hsync latency use container_client; this group is measured on the DataNode.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerMetrics.java
  title: ContainerMetrics.java
- id: HddsDispatcher
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/HddsDispatcher.java
  title: HddsDispatcher.java
- id: KeyValueHandler
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/KeyValueHandler.java
  title: KeyValueHandler.java
- id: Receiver
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/transport/server/Receiver.java
  title: Receiver.java
- id: StreamDataChannelBase
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/impl/StreamDataChannelBase.java
  title: StreamDataChannelBase.java
---

# Overview

ContainerMetrics, updated by HddsDispatcher and KeyValueHandler on every DataNode, keeps a counter (num_<op>), a latency stat (latency_ns_<op>) and a byte counter (bytes_<op>) per container command type. A request is counted when dispatched, so failed requests are included. Short-circuit reads arrive through the domain socket Receiver, which also dispatches through HddsDispatcher: num_local_get_block is a subset of num_get_block (likewise num_local_echo of num_echo, local_bytes_get_block of bytes_get_block). GetBlock served over gRPC is num_get_block minus num_local_get_block. The local_latency_ns_* and local_in_queue_latency_ns_* stats exist only for GetBlock and Echo.

# Use for
* Short-circuit versus gRPC GetBlock rate and share per DataNode
* Operation rate per command type per DataNode
* Average latency of one command type, for example GetBlock or WriteChunk
* Short-circuit queue wait versus total time
* Container delete failures and forced deletes

# Watch out
* Not: latency_ns_read_block as nanoseconds. Why: the name says ns but HddsDispatcher records ms for ReadBlock. Instead: read it as ms and do not compare it with other latency_ns_* stats.
* Not: bytes_get_block or bytes_put_block as data throughput. Why: they count the serialized metadata size, not block data. Instead: bytes_read_chunk and bytes_write_chunk.
* Not: latency_ns_write_chunk num_ops as the WriteChunk count. Why: it is sampled in both the Ratis write and commit stages and on closed-container writes. Instead: num_write_chunk.
* Prefer: For the Ratis state machine (applyTransaction, Raft write path) use csm_metrics; this group is the dispatcher view of every command.
* Prefer: For client-side write and hsync latency use container_client; this group is measured on the DataNode.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `storage_container_metrics_bytes_close_container` | counter | bytes | - | Per-op byte counter for close_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_compact_chunk` | counter | bytes | - | Per-op byte counter for compact_chunk. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_create_container` | counter | bytes | - | Per-op byte counter for create_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_delete_block` | counter | bytes | - | Per-op byte counter for delete_block. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_delete_chunk` | counter | bytes | - | Per-op byte counter for delete_chunk. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_delete_container` | counter | bytes | - | Per-op byte counter for delete_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_echo` | counter | bytes | - | Per-op byte counter for echo. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_finalize_block` | counter | bytes | - | Per-op byte counter for finalize_block. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_close_container` | counter | bytes | - | Per-op counter for close_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_compact_chunk` | counter | bytes | - | Per-op counter for compact_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_create_container` | counter | bytes | - | Per-op counter for create_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_delete_block` | counter | bytes | - | Per-op counter for delete_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_delete_chunk` | counter | bytes | - | Per-op counter for delete_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_delete_container` | counter | bytes | - | Per-op counter for delete_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_echo` | counter | bytes | - | Per-op counter for echo bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_finalize_block` | counter | bytes | - | Per-op counter for finalize_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_get_block` | counter | bytes | - | Per-op counter for get_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_get_committed_block_length` | counter | bytes | - | Per-op counter for get_committed_block_length bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_get_container_checksum_info` | counter | bytes | - | Per-op counter for get_container_checksum_info bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_get_small_file` | counter | bytes | - | Per-op counter for get_small_file bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_list_block` | counter | bytes | - | Per-op counter for list_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_list_chunk` | counter | bytes | - | Per-op counter for list_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_list_container` | counter | bytes | - | Per-op counter for list_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_put_block` | counter | bytes | - | Serialized size in bytes of block metadata written by put_block on already-closed containers (reconciliation path). Not the data bytes. | rate() for throughput; sum across nodes. Zero in normal clusters. | reviewed | KeyValueHandler.java:1204 |
| `storage_container_metrics_bytes_for_closed_container_put_small_file` | counter | bytes | - | Per-op counter for put_small_file bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_read_block` | counter | bytes | - | Per-op counter for read_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_read_chunk` | counter | bytes | - | Per-op counter for read_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_read_container` | counter | bytes | - | Per-op counter for read_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_stream_init` | counter | bytes | - | Per-op counter for stream_init bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_stream_init_with_put_block` | counter | bytes | - | Per-op counter for stream_init_with_put_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_stream_write` | counter | bytes | - | Per-op counter for stream_write bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_update_container` | counter | bytes | - | Per-op counter for update_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_for_closed_container_write_chunk` | counter | bytes | - | Bytes written by write_chunk on containers that are already closed (the closed-container write path used for reconciliation). Incremented in KeyValueHandler. | rate() for throughput; sum across nodes. Zero in normal clusters. | reviewed | KeyValueHandler.java:1204 |
| `storage_container_metrics_bytes_get_block` | counter | bytes | - | Serialized size in bytes of the GetBlock response (block metadata), not the block data read. Incremented in KeyValueHandler after each GetBlock. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:897 |
| `storage_container_metrics_bytes_get_committed_block_length` | counter | bytes | - | Per-op byte counter for get_committed_block_length. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_get_container_checksum_info` | counter | bytes | - | Per-op byte counter for get_container_checksum_info. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_get_small_file` | counter | bytes | - | Bytes of data handled by get_small_file ops on the datanode (data size, not request count). Incremented in the handler after the op. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:1361 |
| `storage_container_metrics_bytes_list_block` | counter | bytes | - | Per-op byte counter for list_block. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_list_chunk` | counter | bytes | - | Per-op byte counter for list_chunk. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_list_container` | counter | bytes | - | Per-op byte counter for list_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_put_block` | counter | bytes | - | Serialized size in bytes of the block metadata (BlockData proto) written by PutBlock, including PutBlock piggybacked on a WriteChunk commit. Not the data bytes. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:731 |
| `storage_container_metrics_bytes_put_small_file` | counter | bytes | - | Bytes of data handled by put_small_file ops on the datanode (data size, not request count). Incremented in the handler after the op. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:1304 |
| `storage_container_metrics_bytes_read_block` | counter | bytes | - | Bytes of data handled by read_block ops on the datanode (data size, not request count). Incremented in the handler after the op. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:2347 |
| `storage_container_metrics_bytes_read_chunk` | counter | bytes | - | Bytes of data handled by read_chunk ops on the datanode (data size, not request count). Incremented in the handler after the op. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:1048 |
| `storage_container_metrics_bytes_read_container` | counter | bytes | - | Per-op byte counter for read_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_read_state_machine` | counter | bytes | - | Bytes of chunk data read by the Ratis state machine from the temp file for its own use, after checksum validation. Part of `storage_container_metrics_bytes_read_chunk`. | rate() per node; sum across nodes. | reviewed | KeyValueHandler.java:1045 |
| `storage_container_metrics_bytes_stream_init` | counter | bytes | - | Per-op byte counter for stream_init. Never incremented: the stream data channel always records bytes under the StreamWrite type. | Do not chart; expected to stay 0. | reviewed | StreamDataChannelBase.java:156 |
| `storage_container_metrics_bytes_stream_init_with_put_block` | counter | bytes | - | Per-op byte counter for stream_init_with_put_block. Never incremented: the stream data channel always records bytes under the StreamWrite type. | Do not chart; expected to stay 0. | reviewed | StreamDataChannelBase.java:156 |
| `storage_container_metrics_bytes_stream_write` | counter | bytes | - | Bytes written to the container file by the Ratis stream data channel (stream write path), counted per buffer write. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | StreamDataChannelBase.java:156 |
| `storage_container_metrics_bytes_update_container` | counter | bytes | - | Per-op byte counter for update_container. Registered for every op type but no code increments it for this op, so it stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_bytes_write_chunk` | counter | bytes | - | Bytes of data handled by write_chunk ops on the datanode (data size, not request count). Incremented in the handler after the op. | rate()/increase() per node; sum across nodes. Use rate() for throughput. | reviewed | KeyValueHandler.java:1162 |
| `storage_container_metrics_container_delete_failed_block_count_not_zero` | counter | count | - | Never updated: incContainerDeleteFailedBlockCountNotZero has no caller anywhere in the repo. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java:56 |
| `storage_container_metrics_container_delete_failed_non_empty` | counter | count | - | Delete container requests rejected because the container still has blocks and the delete was not forced. | increase() per node; any non-zero value deserves attention. | reviewed | KeyValueHandler.java:2552 |
| `storage_container_metrics_container_force_delete` | counter | count | - | Container deletions done with the force flag (for example unhealthy or over-replicated containers). | increase() per node. | reviewed | KeyValueHandler.java:2564 |
| `storage_container_metrics_latency_ns_close_container` | rate | ns | avg_time, num_ops | Latency of close_container ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_compact_chunk` | rate | ns | avg_time, num_ops | Latency of compact_chunk ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_create_container` | rate | ns | avg_time, num_ops | Latency of create_container ops in nanoseconds, including implicit creation triggered by WriteChunk or PutSmallFile. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_delete_block` | rate | ns | avg_time, num_ops | Latency of delete_block ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_delete_chunk` | rate | ns | avg_time, num_ops | Latency of delete_chunk ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_delete_container` | rate | ns | avg_time, num_ops | Latency of delete_container ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_echo` | rate | ns | avg_time, num_ops | Latency of echo ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_finalize_block` | rate | ns | avg_time, num_ops | Latency of finalize_block ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_get_block` | rate | ns | avg_time, num_ops | Latency of get_block ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_get_committed_block_length` | rate | ns | avg_time, num_ops | Latency of get_committed_block_length ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_get_container_checksum_info` | rate | ns | avg_time, num_ops | Latency of get_container_checksum_info ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_get_small_file` | rate | ns | avg_time, num_ops | Latency of get_small_file ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_list_block` | rate | ns | avg_time, num_ops | Latency of list_block ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_list_chunk` | rate | ns | avg_time, num_ops | Latency of list_chunk ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_list_container` | rate | ns | avg_time, num_ops | Latency of list_container ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_put_block` | rate | ns | avg_time, num_ops | Latency of put_block ops in nanoseconds. Also fed by PutBlock piggybacked on a WriteChunk commit and by closed-container put_block, so it can be sampled more than once per dispatched op. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_put_small_file` | rate | ns | avg_time, num_ops | Latency of put_small_file ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_read_block` | rate | ms | avg_time, num_ops | Latency of ReadBlock ops. The name says nanoseconds but HddsDispatcher records milliseconds for this op (oPLatencyMS), so the value is in ms. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. Do not compare directly with other latency_ns_* series. | reviewed | HddsDispatcher.java:935-937 |
| `storage_container_metrics_latency_ns_read_chunk` | rate | ns | avg_time, num_ops | Latency of read_chunk ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_read_container` | rate | ns | avg_time, num_ops | Latency of read_container ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_stream_init` | rate | ns | avg_time, num_ops | Latency of stream_init ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_stream_init_with_put_block` | rate | ns | avg_time, num_ops | Latency of stream_init_with_put_block ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_stream_write` | rate | ns | avg_time, num_ops | Time in nanoseconds of the file channel write only, per stream write call (not the whole handler). | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_update_container` | rate | ns | avg_time, num_ops | Latency of update_container ops on the datanode in nanoseconds, recorded when the handler returns a response. | num_ops: rate() per node. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_latency_ns_write_chunk` | rate | ns | avg_time, num_ops | Latency of write_chunk ops in nanoseconds. Recorded for every dispatch (both Ratis write and commit stages) and for closed-container writes, so num_ops is not equal to num_write_chunk. | num_ops: do not use as the op count, use num_write_chunk. avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | HddsDispatcher.java:408 |
| `storage_container_metrics_local_bytes_echo` | counter | bytes | - | Local-path bytes counter for Echo. Registered, but no code incrementing it for Echo was found; likely stays 0. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java |
| `storage_container_metrics_local_bytes_get_block` | counter | bytes | - | Bytes returned by GetBlock over short-circuit local reads. Part of `storage_container_metrics_bytes_get_block`. | rate()/increase() per node; sum across nodes. | reviewed | KeyValueHandler.java:899 |
| `storage_container_metrics_local_in_queue_latency_ns_echo` | rate | ns | avg_time, num_ops | Time in nanoseconds a short-circuit (local domain socket) echo request waited in the queue before processing. Only GetBlock and Echo are registered. | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | Receiver.java:198 |
| `storage_container_metrics_local_in_queue_latency_ns_get_block` | rate | ns | avg_time, num_ops | Time in nanoseconds a short-circuit (local domain socket) get_block request waited in the queue before processing. Only GetBlock and Echo are registered. | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | Receiver.java:198 |
| `storage_container_metrics_local_latency_ns_echo` | rate | ns | avg_time, num_ops | Total time in nanoseconds of a short-circuit (local domain socket) echo request, taken from the total time of the queue entry. Only GetBlock and Echo are registered. | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | Receiver.java:282 |
| `storage_container_metrics_local_latency_ns_get_block` | rate | ns | avg_time, num_ops | Total time in nanoseconds of a short-circuit (local domain socket) get_block request, taken from the total time of the queue entry. Only GetBlock and Echo are registered. | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | reviewed | Receiver.java:282 |
| `storage_container_metrics_num_close_container` | counter | ops | - | Number of close_container ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_compact_chunk` | counter | ops | - | Number of compact_chunk ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_container_reconciled_with_changes` | counter | count | - | Never updated: incContainerReconciledWithChanges has no caller anywhere in the repo. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java:61 |
| `storage_container_metrics_num_container_reconciled_without_changes` | counter | count | - | Never updated: incContainerReconciledWithoutChanges has no caller anywhere in the repo. | Do not chart; expected to stay 0. | reviewed | ContainerMetrics.java:60 |
| `storage_container_metrics_num_create_container` | counter | ops | - | Number of create_container ops, counted at dispatch (including ones that later fail) plus implicit creation triggered by WriteChunk or PutSmallFile. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_delete_block` | counter | ops | - | Number of delete_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_delete_chunk` | counter | ops | - | Number of delete_chunk ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_delete_container` | counter | ops | - | Number of delete_container ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_echo` | counter | ops | - | Number of echo ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_finalize_block` | counter | ops | - | Number of finalize_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_get_block` | counter | ops | - | Number of get_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_get_committed_block_length` | counter | ops | - | Number of get_committed_block_length ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_get_container_checksum_info` | counter | ops | - | Number of get_container_checksum_info ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_get_small_file` | counter | ops | - | Number of get_small_file ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_list_block` | counter | ops | - | Number of list_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_list_chunk` | counter | ops | - | Number of list_chunk ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_list_container` | counter | ops | - | Number of list_container ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_local_echo` | counter | ops | - | Number of echo ops served over the short-circuit local path. Incremented in Receiver for each local request. Part of `storage_container_metrics_num_echo`. | rate()/increase() per node; sum across nodes. | reviewed | Receiver.java:197 |
| `storage_container_metrics_num_local_get_block` | counter | ops | - | Number of get_block ops served over the short-circuit local path. Incremented in Receiver for each local request. Part of `storage_container_metrics_num_get_block`. | rate()/increase() per node; sum across nodes. | reviewed | Receiver.java:197 |
| `storage_container_metrics_num_ops` | counter | ops | - | Total container ops handled by the datanode, all types. Incremented together with each per-type num_* counter in HddsDispatcher. | rate() per node; sum across nodes. Compare with the per-type num_* counters. | reviewed | ContainerMetrics.java:54 |
| `storage_container_metrics_num_put_block` | counter | ops | - | Number of put_block ops, counted at dispatch (including ones that later fail) plus PutBlock piggybacked on a WriteChunk commit. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_put_small_file` | counter | ops | - | Number of put_small_file ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_read_block` | counter | ops | - | Number of read_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_read_chunk` | counter | ops | - | Number of read_chunk ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_read_container` | counter | ops | - | Number of read_container ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_read_state_machine` | counter | ops | - | Number of chunk reads done by the Ratis state machine from the temp file (not client reads). Part of `storage_container_metrics_num_read_chunk`. | rate() per node; sum across nodes. | reviewed | KeyValueHandler.java:1046 |
| `storage_container_metrics_num_stream_init` | counter | ops | - | Number of stream_init ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_stream_init_with_put_block` | counter | ops | - | Number of stream_init_with_put_block ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_stream_write` | counter | ops | - | Number of write calls on the stream data channel (one per buffer written), not dispatcher requests. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_update_container` | counter | ops | - | Number of update_container ops received by the datanode, counted when the request is dispatched, including ones that later fail. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |
| `storage_container_metrics_num_write_chunk` | counter | ops | - | Number of write_chunk ops received by the datanode, counted when the request is dispatched, including ones that later fail. WriteChunk is counted once, in the Ratis write stage only. | rate()/increase() per node; sum across nodes. | reviewed | HddsDispatcher.java:244-249 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `storage_container_metrics_bytes_close_container` | Per-op byte counter for close_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_compact_chunk` | Per-op byte counter for compact_chunk. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_create_container` | Per-op byte counter for create_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_delete_block` | Per-op byte counter for delete_block. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_delete_chunk` | Per-op byte counter for delete_chunk. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_delete_container` | Per-op byte counter for delete_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_echo` | Per-op byte counter for echo. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_finalize_block` | Per-op byte counter for finalize_block. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_close_container` | Per-op counter for close_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_compact_chunk` | Per-op counter for compact_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_create_container` | Per-op counter for create_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_delete_block` | Per-op counter for delete_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_delete_chunk` | Per-op counter for delete_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_delete_container` | Per-op counter for delete_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_echo` | Per-op counter for echo bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_finalize_block` | Per-op counter for finalize_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_get_block` | Per-op counter for get_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_get_committed_block_length` | Per-op counter for get_committed_block_length bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_get_container_checksum_info` | Per-op counter for get_container_checksum_info bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_get_small_file` | Per-op counter for get_small_file bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_list_block` | Per-op counter for list_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_list_chunk` | Per-op counter for list_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_list_container` | Per-op counter for list_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_put_small_file` | Per-op counter for put_small_file bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_read_block` | Per-op counter for read_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_read_chunk` | Per-op counter for read_chunk bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_read_container` | Per-op counter for read_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_stream_init` | Per-op counter for stream_init bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_stream_init_with_put_block` | Per-op counter for stream_init_with_put_block bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_stream_write` | Per-op counter for stream_write bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_for_closed_container_update_container` | Per-op counter for update_container bytes on closed containers. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_get_committed_block_length` | Per-op byte counter for get_committed_block_length. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_get_container_checksum_info` | Per-op byte counter for get_container_checksum_info. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_list_block` | Per-op byte counter for list_block. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_list_chunk` | Per-op byte counter for list_chunk. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_list_container` | Per-op byte counter for list_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_read_container` | Per-op byte counter for read_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_bytes_stream_init` | Per-op byte counter for stream_init. Never incremented: the stream data channel always records bytes under the StreamWrite type. |
| `storage_container_metrics_bytes_stream_init_with_put_block` | Per-op byte counter for stream_init_with_put_block. Never incremented: the stream data channel always records bytes under the StreamWrite type. |
| `storage_container_metrics_bytes_update_container` | Per-op byte counter for update_container. Registered for every op type but no code increments it for this op, so it stays 0. |
| `storage_container_metrics_container_delete_failed_block_count_not_zero` | Never updated: incContainerDeleteFailedBlockCountNotZero has no caller anywhere in the repo. |
| `storage_container_metrics_local_bytes_echo` | Local-path bytes counter for Echo. Registered, but no code incrementing it for Echo was found; likely stays 0. |
| `storage_container_metrics_num_container_reconciled_with_changes` | Never updated: incContainerReconciledWithChanges has no caller anywhere in the repo. |
| `storage_container_metrics_num_container_reconciled_without_changes` | Never updated: incContainerReconciledWithoutChanges has no caller anywhere in the repo. |

# Examples

* GetBlock per second, short-circuit vs gRPC (unit `ops`)

```promql
label_replace(sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m])), "path", "short-circuit", "", "") or label_replace(sum by (instance) (rate(storage_container_metrics_num_get_block[1m])) - sum by (instance) (rate(storage_container_metrics_num_local_get_block[1m])), "path", "gRPC", "", "")
```

* Share of GetBlock served by short-circuit (unit `percentunit`)

```promql
sum(rate(storage_container_metrics_num_local_get_block[5m])) / sum(rate(storage_container_metrics_num_get_block[5m]))
```

* GetBlock average latency, weighted across DataNodes (unit `ns`)

```promql
sum(rate(storage_container_metrics_latency_ns_get_block_num_ops[1m]) * storage_container_metrics_latency_ns_get_block_avg_time) / sum(rate(storage_container_metrics_latency_ns_get_block_num_ops[1m]))
```

* Short-circuit GetBlock total time per DataNode (unit `ns`)

```promql
max by (instance) (storage_container_metrics_local_latency_ns_get_block_avg_time)
```

# See also
* [DataNode Ratis state machine](csm_metrics.md) - related group
* [DataNode request dispatcher](hdds_dispatcher.md) - related group
* [DataNode gRPC server and read executor](xceiver_server.md) - related group
* [DataNode disk read and write IO](volume_io.md) - related group
* [DataNode read path](../topics/datanode-read-path.md) - topic
* [DataNode write path](../topics/datanode-write-path.md) - topic

# Sources

* [ContainerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerMetrics.java)
* [HddsDispatcher.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/impl/HddsDispatcher.java)
* [KeyValueHandler.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/KeyValueHandler.java)
* [Receiver.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/transport/server/Receiver.java)
* [StreamDataChannelBase.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/impl/StreamDataChannelBase.java)
