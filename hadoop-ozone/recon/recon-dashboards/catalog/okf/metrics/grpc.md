---
type: Ozone Metric Group
title: OM gRPC server
description: Request rate, queue and processing time, bytes and connections of the Ozone Manager gRPC server, used by clients (for example the S3 Gateway) only when the gRPC OM transport is configured; reported by OM only.
tags:
- grpc
- om
- latency
- throughput
- connections
x-ozone-group: grpc
x-ozone-services:
- om
x-ozone-prefixes:
- grpc_grpc_processing_
- grpc_grpc_queue_
- grpc_unknown_messages_
x-ozone-aliases:
- OM gRPC
- gRPC latency
- gRPC processing time
- gRPC queue time
- gRPC connections
- S3 gateway to OM
- open client connections
- gRPC bytes
- gRPC throughput
- OM transport
x-ozone-metrics: 7
x-ozone-review:
  reviewed: 7
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: grpc_grpc_*_avg_time in milliseconds
  why: the unit is ns, unlike Hadoop RPC
  instead: use unit ns
- term: rate() on grpc_grpc_processing_time_avg_time
  why: avg_time is a gauge of the last interval
  instead: chart as is per OM, or weight by rate of num_ops
x-ozone-prefer:
- For the Hadoop RPC server of OM (port 9862) use rpc; this group is the separate gRPC server.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: GrpcMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetrics.java
  title: GrpcMetrics.java
- id: GrpcMetricsServerRequestInterceptor
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerRequestInterceptor.java
  title: GrpcMetricsServerRequestInterceptor.java
- id: GrpcMetricsServerResponseInterceptor
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerResponseInterceptor.java
  title: GrpcMetricsServerResponseInterceptor.java
- id: GrpcMetricsServerTransportFilter
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerTransportFilter.java
  title: GrpcMetricsServerTransportFilter.java
---

# Overview

GrpcMetrics, updated by GrpcMetricsServerRequestInterceptor and the transport listener of the OM gRPC server (GrpcOzoneManagerServer). Only Ozone Manager exports these series, one per OM. Queue time runs from the call being accepted to its first request message, processing time from that message to the call completing, both in ns. Byte counters count serialized protobuf messages. The unknown_messages counters should stay at 0. The default OM client transport is Hadoop RPC (ozone.om.transport.class), so these series stay at 0 unless clients are configured to use the gRPC transport.

# Use for
* gRPC request rate per OM
* gRPC processing and queue time per OM
* Open gRPC client connections per OM
* gRPC bytes in and out per second

# Watch out
* Not: grpc_grpc_*_avg_time in milliseconds. Why: the unit is ns, unlike Hadoop RPC. Instead: use unit ns.
* Not: rate() on grpc_grpc_processing_time_avg_time. Why: avg_time is a gauge of the last interval. Instead: chart as is per OM, or weight by rate of num_ops.
* Prefer: For the Hadoop RPC server of OM (port 9862) use rpc; this group is the separate gRPC server.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `grpc_grpc_processing_time` | rate | ns | avg_time, num_ops | ConcurrentMutableRate of nanoseconds from the first request message of a gRPC call being received to the call completing. Created only by the Ozone Manager gRPC server (GrpcOzoneManagerServer). | num_ops: rate() for gRPC call rate. avg_time is a gauge in ns (last interval with samples); chart per OM, never rate(). Percentile series, if enabled, are per node only. | reviewed | GrpcMetrics.java:86 |
| `grpc_grpc_queue_time` | rate | ns | avg_time, num_ops | ConcurrentMutableRate of nanoseconds from the call being accepted by the interceptor to its first request message arriving (startTime - receivedTime). Despite the name it is not a server thread-pool queue wait. OM gRPC server only. | num_ops: rate(). avg_time is a gauge in ns; chart per OM, never rate(). | reviewed | GrpcMetrics.java:80 |
| `grpc_num_open_client_connections` | gauge | count | - | Gauge: currently open gRPC client transports on the OM gRPC server. Incremented on transport ready, decremented on transport termination. | Plot as is per OM. Never rate(). | reviewed | GrpcMetrics.java:93 |
| `grpc_received_bytes` | counter | bytes | - | Counter: bytes of request messages received by the OM gRPC server (serialized message size). | rate() for inbound throughput; sum across OMs. | reviewed | GrpcMetrics.java:72 |
| `grpc_sent_bytes` | counter | bytes | - | Counter: bytes of response messages sent by the OM gRPC server. | rate() for outbound throughput; sum across OMs. | reviewed | GrpcMetrics.java:69 |
| `grpc_unknown_messages_received` | counter | count | - | Counter: received gRPC messages that are not protobuf AbstractMessage instances (bytes counted as 0). Practically never nonzero. | increase() over the window; alert on > 0. | reviewed | GrpcMetrics.java:78 |
| `grpc_unknown_messages_sent` | counter | count | - | Counter: sent gRPC messages that are not protobuf AbstractMessage instances (bytes counted as 0). Practically never nonzero. | increase() over the window; alert on > 0. | reviewed | GrpcMetrics.java:75 |

# Examples

* gRPC calls per second per OM (unit `ops`)

```promql
sum by (instance) (rate(grpc_grpc_processing_time_num_ops[1m]))
```

* gRPC processing time per OM (unit `ns`)

```promql
max by (instance) (grpc_grpc_processing_time_avg_time)
```

* gRPC queue time per OM (unit `ns`)

```promql
max by (instance) (grpc_grpc_queue_time_avg_time)
```

* Open gRPC client connections per OM (unit `short`)

```promql
max by (instance) (grpc_num_open_client_connections)
```

# See also
* [Hadoop RPC server](rpc.md) - related group
* [Hadoop RPC per method](rpcdetailed.md) - related group
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic

# Sources

* [GrpcMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetrics.java)
* [GrpcMetricsServerRequestInterceptor.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerRequestInterceptor.java)
* [GrpcMetricsServerResponseInterceptor.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerResponseInterceptor.java)
* [GrpcMetricsServerTransportFilter.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/grpc/metrics/GrpcMetricsServerTransportFilter.java)
