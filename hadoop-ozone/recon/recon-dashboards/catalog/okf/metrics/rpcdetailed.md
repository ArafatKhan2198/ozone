---
type: Ozone Metric Group
title: Hadoop RPC per method
description: Per-method RPC call counts and processing time on OM, SCM and Recon RPC servers, including leader-redirect exceptions; method names are shared by several protocols.
tags:
- rpc
- method
- latency
- om
- scm
- leader
x-ozone-group: rpcdetailed
x-ozone-services:
- om
- recon
- scm
x-ozone-prefixes:
- rpcdetailed_new_proxy
- rpcdetailed_om_leader_
- rpcdetailed_om_not_
x-ozone-aliases:
- RPC per method
- submitRequest
- not leader exception
- OM not leader
- leader not ready
- ServerNotLeaderException
- RPC method latency
- leader redirect
- SCM block location
- RPC calls by method
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 5
  low_confidence: 4
  unresolved: 1
  never_update: 0
x-ozone-not:
- term: rpcdetailed_submit_request across ports
  why: OM, SCM admin, SCM security and datanode heartbeat all use the name submitRequest
  instead: filter component and port, or use the port label to split
- term: rpcdetailed_new_proxy as a known operation
  why: no Hadoop RPC method of that name was found in the code
  instead: do not build panels on it
x-ozone-prefer:
- For the total queue and processing time of a port use rpc.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: RpcDetailedMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/ipc/metrics/RpcDetailedMetrics.java
  title: RpcDetailedMetrics.java
---

# Overview

RpcDetailedMetrics from hadoop-common, updated by the IPC Server with the call's detailed metrics name after each RPC (processing time minus lock wait, in ms). The name is the RPC method, or the exception class simple name when the call failed, so the not-leader and leader-not-ready entries count redirected calls. Several Ozone protocols share the method name submitRequest (OM client, SCM admin, SCM security, SCM secret key, SCM datanode heartbeat), so tell them apart with the port label. Reported by every service with a Hadoop RPC server; only the methods that were called exist as series, and one series exists per RPC port.

# Use for
* RPC calls per second for the OM client submitRequest, filtered by component and port
* Calls redirected by a non-leader OM or SCM (failover churn)
* Block location protocol calls from OM to SCM (send, the entry point for block allocation)
* Average processing time of one RPC method

# Watch out
* Not: rpcdetailed_submit_request across ports. Why: OM, SCM admin, SCM security and datanode heartbeat all use the name submitRequest. Instead: filter component and port, or use the port label to split.
* Not: rpcdetailed_new_proxy as a known operation. Why: no Hadoop RPC method of that name was found in the code. Instead: do not build panels on it.
* Prefer: For the total queue and processing time of a port use rpc.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rpcdetailed_new_proxy` | rate | ms | avg_time, num_ops | Per-method RPC rate for a method or call named newProxy. The origin of this name was not found in Ozone code; the name implies proxy creation. Samples are RPC processing time in ms, from Hadoop RpcDetailedMetrics. | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | unresolved | RpcDetailedMetrics.java:88 |
| `rpcdetailed_om_leader_not_ready_exception` | rate | ms | avg_time, num_ops | RPC calls on an OM that ended with OMLeaderNotReadyException (exception class simple name used as the method name for a failed call). Samples are RPC processing time in ms excluding lock wait (default rpc.metrics.time.unit). | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | reviewed | RpcDetailedMetrics.java:88 |
| `rpcdetailed_om_not_leader_exception` | rate | ms | avg_time, num_ops | RPC calls on an OM that ended with OMNotLeaderException (exception class simple name used as the method name for a failed call). Samples are RPC processing time in ms excluding lock wait (default rpc.metrics.time.unit). | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | reviewed | RpcDetailedMetrics.java:88 |
| `rpcdetailed_send` | rate | ms | avg_time, num_ops | RPC calls to the send method of the SCM block location protocol (ScmBlockLocationProtocol, the entry point for all block requests such as block allocation, e.g. from OM), seen on the SCM block client RPC port. Samples are RPC processing time in ms excluding lock wait. The datanode container protocol also has a send, but that is gRPC, not Hadoop RPC. | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | reviewed | RpcDetailedMetrics.java:88 |
| `rpcdetailed_server_not_leader_exception` | rate | ms | avg_time, num_ops | RPC calls that ended with org.apache.hadoop.hdds.ratis.ServerNotLeaderException (exception class simple name used as the method name). Thrown by SCM, e.g. SCMDatanodeProtocolServer.java:265. Samples are RPC processing time in ms excluding lock wait. | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | reviewed | RpcDetailedMetrics.java:88 |
| `rpcdetailed_submit_request` | rate | ms | avg_time, num_ops | RPC calls to a submitRequest method, the single entry point of several Ozone protocols: OM client (OmClientProtocol.proto:2898), SCM admin, SCM security, SCM secret key and SCM datanode heartbeat. The method name does not say which service; tell them apart by the RPC port tag and host. Samples are RPC processing time in ms excluding lock wait. | num_ops: rate()/increase() per port and host. avg_time: plot as is, weight by num_ops rate across nodes; never rate() it. Shown per RPC server port. | reviewed | RpcDetailedMetrics.java:88 |

# Examples

* OM client submitRequest calls per second (unit `ops`)

```promql
sum by (instance) (rate(rpcdetailed_submit_request_num_ops{component="om"}[1m]))
```

* Calls redirected by a non-leader OM (unit `short`)

```promql
sum by (instance) (increase(rpcdetailed_om_not_leader_exception_num_ops[5m]))
```

* SCM block location protocol send calls per second (unit `ops`)

```promql
sum by (instance) (rate(rpcdetailed_send_num_ops{component="scm"}[1m]))
```

* submitRequest average processing time per OM (unit `ms`)

```promql
max by (instance) (rpcdetailed_submit_request_avg_time{component="om"})
```

# See also
* [Hadoop RPC server](rpc.md) - related group
* [OM gRPC server](grpc.md) - related group
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic

# Sources

* [RpcDetailedMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/ipc/metrics/RpcDetailedMetrics.java)
