---
type: Ozone Metric Group
title: Hadoop RPC server
description: Queue, processing time, throughput, connections and auth counters of every Hadoop RPC server port, reported by OM, SCM, DataNode and Recon; chart one service by component label.
tags:
- rpc
- latency
- queue
- om
- scm
- datanode
x-ozone-group: rpc
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- rpc_rpc_lock_
- rpc_rpc_processing_
- rpc_rpc_queue_
x-ozone-aliases:
- RPC latency
- RPC queue
- queue time
- processing time
- call queue length
- handler saturation
- open connections
- authentication failures
- slow calls
- client backoff
- RPC throughput
- Hadoop IPC
x-ozone-metrics: 20
x-ozone-review:
  reviewed: 20
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum or avg of the 60s/300s percentile gauges across nodes
  why: percentiles cannot be combined
  instead: chart per instance, or max by (instance)
- term: sum of rpc_* without a component or port filter
  why: OM, SCM, DataNode and Recon all report the same names, and one service has several ports
  instead: filter component="om" and group by instance or port
- term: rpc_rpc_authorization_* as per-call counts
  why: the ACL check runs once per connection
  instead: read them as connections
x-ozone-prefer:
- For per-method RPC counts and latency use rpcdetailed; this group has one total per RPC port.
- For the OM gRPC server (S3 Gateway to OM) use grpc.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: RpcMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ipc_/metrics/RpcMetrics.java
  title: RpcMetrics.java
---

# Overview

RpcMetrics from hadoop-common, updated by the IPC Server (Ozone copy in org.apache.hadoop.ipc_.Server) for each RPC port a service opens. Every service that runs a Hadoop RPC server (OM, SCM, DataNode, Recon) exports the same names, so the series carry the labels component, instance, port and servername (for example OzoneManagerService on 9862). Queue time is the wait before a handler picks a call up, processing time is the handler run time, both in ms. Each time stat also has 60s and 300s percentile gauges and a 60s/300s num_ops window sample count. Lock wait time is filled by Ozone Manager only. On a DataNode the only RPC server is the reconfigure protocol (port 19864), so DataNode values there are not data-path traffic. The authentication and authorization counters count connections, not calls.

# Use for
* RPC queue time and processing time of one service, for example OM
* Handler saturation: call queue length and client backoff
* RPC calls per second per service or per port
* Open and dropped RPC connections
* Authentication and authorization failures
* Inbound and outbound RPC bytes per second

# Watch out
* Not: sum or avg of the 60s/300s percentile gauges across nodes. Why: percentiles cannot be combined. Instead: chart per instance, or max by (instance).
* Not: sum of rpc_* without a component or port filter. Why: OM, SCM, DataNode and Recon all report the same names, and one service has several ports. Instead: filter component="om" and group by instance or port.
* Not: rpc_rpc_authorization_* as per-call counts. Why: the ACL check runs once per connection. Instead: read them as connections.
* Prefer: For per-method RPC counts and latency use rpcdetailed; this group has one total per RPC port.
* Prefer: For the OM gRPC server (S3 Gateway to OM) use grpc.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rpc_call_queue_length` | gauge | count | - | Number of RPC calls waiting in the server call queue at snapshot time (Server.getCallQueueLen). | Plot as is per node, or max across nodes. A sustained non-zero value means handlers are saturated. Do not rate(). | reviewed | RpcMetrics.java:167 |
| `rpc_num_dropped_connections` | counter | count | - | Total connections the RPC server closed at accept time because the connection manager was full (too many connections), since start. | Monotonic since process start (resets on restart); use increase() over the range to see new drops. Sum across nodes. | reviewed | RpcMetrics.java:171 |
| `rpc_num_open_connections` | gauge | count | - | Number of client connections currently open on the RPC server. | Plot as is per node; sum across nodes only if you want a cluster total of connections. Do not rate(). | reviewed | RpcMetrics.java:153 |
| `rpc_received_bytes` | counter | bytes | - | Total bytes received by the RPC server from clients since start. Incremented per request in incrReceivedBytes. | rate() for inbound throughput; sum across nodes if wanted. | reviewed | RpcMetrics.java:120 |
| `rpc_rpc_authentication_failures` | counter | count | - | Count of RPC connections that failed authentication, since start. | increase() over the dashboard range; alert on any non-zero rate. | reviewed | RpcMetrics.java:135 |
| `rpc_rpc_authentication_successes` | counter | count | - | Count of RPC connections that passed authentication, since start. | rate() or increase(); compare with failures for a failure ratio. | reviewed | RpcMetrics.java:137 |
| `rpc_rpc_authorization_failures` | counter | count | - | Count of client connections rejected by service-level authorization (ACL check, once per connection), since start. | increase() over the dashboard range; alert on any non-zero rate. | reviewed | RpcMetrics.java:139 |
| `rpc_rpc_authorization_successes` | counter | count | - | Count of client connections that passed service-level authorization (ACL check, once per connection, not per call), since start. | rate() or increase(); compare with failures for a failure ratio. | reviewed | RpcMetrics.java:141 |
| `rpc_rpc_client_backoff` | counter | count | - | Count of requests the server told clients to back off from because the call queue was full or over its threshold (FairCallQueue backoff), since start. | rate() or increase(); a non-zero rate means the server is overloaded. | reviewed | RpcMetrics.java:143 |
| `rpc_rpc_lock_wait_time` | rate | ms | avg_time, num_ops, percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99 | Time an RPC call spent waiting for the service lock, sampled once per processed call. Only Ozone Manager fills it (OzoneManagerLock sets Timing.LOCKWAIT); SCM and datanode report 0. Per-interval quantile series (60s and 300s windows) have names ending 60sNNth_percentile_latency and 300sNNth_percentile_latency. | num_ops: rate(). avg_time: plot as is, never rate(); weight by rate(num_ops) to combine nodes. Percentile gauges: per node only, never average across nodes. Only OM records lock wait; other services stay 0. | reviewed | RpcMetrics.java:126 |
| `rpc_rpc_lock_wait_time300s_num_ops` | gauge | count | - | Number of lock wait samples in the last published 300 second quantile window; the sample count behind the 300s percentile gauges. Part of `rpc_rpc_lock_wait_time`. | Plot as is per node to judge whether the 300s percentiles have enough samples. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_lock_wait_time60s_num_ops` | gauge | count | - | Number of lock wait samples in the last published 60 second quantile window; the sample count behind the 60s percentile gauges. Part of `rpc_rpc_lock_wait_time`. | Plot as is per node to judge whether the 60s percentiles have enough samples. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_processing_time` | rate | ms | avg_time, num_ops, percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99 | Time a handler spent running an RPC call after taking it off the queue, sampled once per call. Unit is milliseconds. Percentile series cover 60s and 300s windows. | num_ops: rate() gives RPC throughput. avg_time: plot as is, never rate(); weight by rate(num_ops) across nodes. Percentile gauges: per node only, never average across nodes. | reviewed | RpcMetrics.java:128 |
| `rpc_rpc_processing_time300s_num_ops` | gauge | count | - | Number of processing time samples in the last published 300 second quantile window; the sample count behind the 300s percentile gauges. Part of `rpc_rpc_processing_time`. | Plot as is per node. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_processing_time60s_num_ops` | gauge | count | - | Number of processing time samples in the last published 60 second quantile window; the sample count behind the 60s percentile gauges. Part of `rpc_rpc_processing_time`. | Plot as is per node. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_queue_time` | rate | ms | avg_time, num_ops, percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99 | Time an RPC call waited in the call queue before a handler picked it up, sampled once per call. Unit is milliseconds. Percentile series cover 60s and 300s windows. | num_ops: rate(). avg_time: plot as is, never rate(); weight by rate(num_ops) across nodes. Percentile gauges: per node only, never average across nodes. Rising queue time means handlers are saturated. | reviewed | RpcMetrics.java:124 |
| `rpc_rpc_queue_time300s_num_ops` | gauge | count | - | Number of queue time samples in the last published 300 second quantile window; the sample count behind the 300s percentile gauges. Part of `rpc_rpc_queue_time`. | Plot as is per node. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_queue_time60s_num_ops` | gauge | count | - | Number of queue time samples in the last published 60 second quantile window; the sample count behind the 60s percentile gauges. Part of `rpc_rpc_queue_time`. | Plot as is per node. Do not rate(). | reviewed | MutableQuantiles.java:133 |
| `rpc_rpc_slow_calls` | counter | count | - | Count of RPC calls whose processing time exceeded mean + 3 standard deviations of processing time, once more than 1024 samples exist. Only counted when slow-RPC logging is enabled; Ozone's Server has no fixed time threshold. Part of `rpc_rpc_processing_time`. | rate() or increase(); compare with rate of rpc_rpc_processing_time num_ops for a slow-call ratio. | reviewed | RpcMetrics.java:147 |
| `rpc_sent_bytes` | counter | bytes | - | Total bytes sent by the RPC server to clients since start. Incremented per response in incrSentBytes. | rate() for outbound throughput; sum across nodes if wanted. | reviewed | RpcMetrics.java:121 |

# Examples

* OM RPC queue time (avg of last interval) per OM (unit `ms`)

```promql
max by (instance) (rpc_rpc_queue_time_avg_time{component="om"})
```

* RPC calls per second by service (unit `ops`)

```promql
sum by (component) (rate(rpc_rpc_processing_time_num_ops[1m]))
```

* OM RPC processing time, weighted across OMs (unit `ms`)

```promql
sum(rate(rpc_rpc_processing_time_num_ops{component="om"}[1m]) * rpc_rpc_processing_time_avg_time{component="om"}) / sum(rate(rpc_rpc_processing_time_num_ops{component="om"}[1m]))
```

* RPC call queue length by service (unit `short`)

```promql
max by (component) (rpc_call_queue_length)
```

# See also
* [Hadoop RPC per method](rpcdetailed.md) - related group
* [OM gRPC server](grpc.md) - related group
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [OM request rates and latency](../topics/om-request-rates-latency.md) - topic
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic
* [S3 Gateway request rate, errors and latency](../topics/s3-gateway-requests.md) - topic

# Sources

* [RpcMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ipc_/metrics/RpcMetrics.java)
