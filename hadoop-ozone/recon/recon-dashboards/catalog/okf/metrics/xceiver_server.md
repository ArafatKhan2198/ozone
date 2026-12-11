---
type: Ozone Metric Group
title: DataNode gRPC server and read executor
description: Open client connections and shared read executor threads and queue on each DataNode, to spot read saturation.
tags:
- datanode
- grpc
- read
- threads
- saturation
x-ozone-group: xceiver_server
x-ozone-services:
- datanode
x-ozone-prefixes:
- xceiver_server_grpc_
x-ozone-aliases:
- read executor
- read thread pool
- read queue
- client connections
- gRPC connections
- read saturation
- short-circuit read threads
- XceiverServerGrpc
- read backlog
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: a non-zero active thread count as a problem
  why: only active close to the maximum together with a non-empty queue shows saturation
  instead: chart active, max and read_executor_queue_length together
x-ozone-prefer:
- For request rates and latency per command use hdds_dispatcher or storage_container; for generic gRPC server metrics use grpc.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: XceiverServerGrpcMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/transport/server/XceiverServerGrpcMetrics.java
  title: XceiverServerGrpcMetrics.java
---

# Overview

XceiverServerGrpcMetrics on the DataNode shows the open gRPC client transports (incremented on transportReady, decremented on transportTerminated) and the state of the shared read executor that serves both gRPC and domain socket reads: active threads, maximum pool size and queued requests. All four are gauges, one series per DataNode.

# Use for
* Read executor saturation: active threads against the maximum
* Read requests waiting in the queue
* Open client connections per DataNode

# Watch out
* Not: a non-zero active thread count as a problem. Why: only active close to the maximum together with a non-empty queue shows saturation. Instead: chart active, max and read_executor_queue_length together.
* Prefer: For request rates and latency per command use hdds_dispatcher or storage_container; for generic gRPC server metrics use grpc.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `xceiver_server_grpc_metrics_active_client_connections` | gauge | count | - | Open gRPC client transports on the datanode: incremented on transportReady, decremented on transportTerminated. | Plot as is per node; sum across nodes for cluster total. | reviewed | XceiverServerGrpcMetrics.java:77 |
| `xceiver_server_grpc_metrics_active_read_executor_threads` | gauge | count | - | Threads currently running tasks in the datanode shared read executor (gRPC and domain socket reads). | Plot as is per node; compare with max_read_executor_threads. | reviewed | XceiverServerGrpcMetrics.java:77 |
| `xceiver_server_grpc_metrics_max_read_executor_threads` | gauge | count | - | Maximum pool size of the datanode shared read executor. | Plot as is; use as the saturation ceiling for active_read_executor_threads. | reviewed | XceiverServerGrpcMetrics.java:77 |
| `xceiver_server_grpc_metrics_read_executor_queue_length` | gauge | count | - | Read requests waiting in the shared read executor queue. | Plot as is per node; sustained non-zero means read executor saturation. | reviewed | XceiverServerGrpcMetrics.java:77 |

# Examples

* Read executor threads, active vs max (unit `percentunit`)

```promql
max by (instance) (xceiver_server_grpc_metrics_active_read_executor_threads) / max by (instance) (xceiver_server_grpc_metrics_max_read_executor_threads)
```

* Read requests waiting (unit `short`)

```promql
max by (instance) (xceiver_server_grpc_metrics_read_executor_queue_length)
```

* Open client connections (unit `short`)

```promql
sum by (instance) (xceiver_server_grpc_metrics_active_client_connections)
```

# See also
* [DataNode request dispatcher](hdds_dispatcher.md) - related group
* [DataNode container operations](storage_container.md) - related group
* [OM gRPC server](grpc.md) - related group

# Sources

* [XceiverServerGrpcMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/transport/server/XceiverServerGrpcMetrics.java)
