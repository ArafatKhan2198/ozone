---
type: Ozone Monitoring Topic
title: RPC and gRPC request load per service
description: Hadoop RPC and OM gRPC request rate, queue time, processing time, handler saturation and authentication failures per service (OM, SCM, DataNode, Recon), selected by the component label.
tags:
- rpc
- grpc
- latency
- queue
- auth
x-ozone-aliases:
- RPC
- RPC latency
- RPC queue
- slow RPC
- handler saturation
- call queue
- backoff
- authentication failures
- gRPC
- connections
x-ozone-groups:
  primary:
  - rpc
  - rpcdetailed
  secondary:
  - grpc
  - ratis_grpc
  - ugi_metrics
  - http_server2
  - netty_metrics
x-ozone-not:
- term: sum of rpc_* without a component filter
  why: OM, SCM, DataNode and Recon export the same names, and one service has several ports
  instead: filter component and group by instance or servername
- term: avg or sum of 60s/300s percentile gauges across nodes
  why: percentiles cannot be combined
  instead: max by (instance)
- term: grpc_grpc_*_avg_time in ms
  why: gRPC metrics are nanoseconds, Hadoop RPC is ms
  instead: unit ns for grpc, ms for rpc
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* RPC requests per second per service
* RPC queue and processing time of OM, SCM, DataNode or Recon
* Are RPC handlers saturated (call queue length, client backoff, slow calls)
* Authentication or authorization failures per service
* OM gRPC (S3 Gateway to OM) rate, queue and processing time
* Kerberos login failures, HTTP thread pool, Netty memory

# Key metrics
Labels: `component` (om, scm, datanode, recon), `instance`, `port`, `servername` (protocol). `rpc_*` times are ms.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Calls per second | `rpc_rpc_processing_time_num_ops` | [Hadoop RPC server](../metrics/rpc.md) | `sum by (component) (rate(...[1m]))` |
| Queue time | `rpc_rpc_queue_time_avg_time`, `..._queue_time60s99th_percentile_latency` | same | gauge per instance; p99 `max by (instance)` |
| Processing time | `rpc_rpc_processing_time_avg_time`, `..._time60s99th_percentile_latency` | same | weight avg by `num_ops` rate |
| Saturation | `rpc_call_queue_length`, `rpc_rpc_client_backoff`, `rpc_rpc_slow_calls` | same | gauge; `increase()` |
| Auth failures | `rpc_rpc_authentication_failures`, `rpc_rpc_authorization_failures` | same | `increase()` per component |
| Connections, bytes | `rpc_num_open_connections`, `rpc_received_bytes`, `rpc_sent_bytes` | same | gauge; `rate()` |
| Per method | `rpcdetailed_submit_request_num_ops`, `rpcdetailed_om_not_leader_exception_num_ops` | [Hadoop RPC per method](../metrics/rpcdetailed.md) | filter `component`; `rate()` / `increase()` |
| OM gRPC (only if the gRPC OM transport is configured) | `grpc_grpc_processing_time_num_ops`, `_queue_time_avg_time` (ns) | [OM gRPC server](../metrics/grpc.md) | `rate()`; gauge per OM |
| Ratis AppendEntries retries | `ratis_grpc_log_appender_num_retries` | [Ratis gRPC log appender](../metrics/ratis_grpc.md) | `increase()`, leader only |
| Kerberos | `ugi_metrics_login_failure_num_ops`, `ugi_metrics_renewal_failures_total` | [Kerberos login](../metrics/ugi_metrics.md) | `increase()` |
| HTTP pool | `http_server2_metrics_http_server_thread_queue_waiting_task_count` | [HTTP server](../metrics/http_server2.md) | gauge by component |
| Direct memory | `netty_metrics_used_direct_mem` | [Netty](../metrics/netty_metrics.md) | gauge per instance |

# Panels to build
* Calls per second by component; queue and processing time per OM (ms).
* Call queue length, backoff, auth failures per service; OM gRPC rate (ns).

# Examples
* RPC calls per second by service
```promql
sum by (component) (rate(rpc_rpc_processing_time_num_ops[1m]))
```
* OM RPC queue time per OM and port (ms)
```promql
max by (instance, servername) (rpc_rpc_queue_time_avg_time{component="om"})
```
* OM RPC p99 queue time per OM (ms)
```promql
max by (instance) (rpc_rpc_queue_time60s99th_percentile_latency{component="om"})
```
* OM RPC processing time, weighted across OMs (ms)
```promql
sum(rate(rpc_rpc_processing_time_num_ops{component="om"}[1m]) * rpc_rpc_processing_time_avg_time{component="om"}) / sum(rate(rpc_rpc_processing_time_num_ops{component="om"}[1m]))
```
* OM gRPC calls per second per OM
```promql
sum by (instance) (rate(grpc_grpc_processing_time_num_ops[1m]))
```

# Watch out
* Same names on every service: always filter or group by `component`. `submit_request` is shared by several protocols; split by `port`.
* `avg_time` keeps its last value while idle.
* `rpc_rpc_authorization_*` count connections (ACL check once per connection), not calls.
* Sustained `rpc_call_queue_length` above 0 and rising `client_backoff` mean saturated handlers.
* `ratis_grpc_*` is updated on the Raft leader only; followers stay empty.

# See also
* [Hadoop RPC server](../metrics/rpc.md) - all RPC totals
* [OM gRPC server](../metrics/grpc.md) - S3 Gateway to OM
* [Hadoop RPC per method](../metrics/rpcdetailed.md) - per method counts
