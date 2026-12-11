---
type: Ozone Monitoring Topic
title: S3 Gateway request rate, errors and latency
description: S3 API request rate, error rate and latency per operation (PutObject, GetObject, multipart, list, delete), reported by each S3 Gateway, with OM-side load and gateway health.
tags:
- s3
- gateway
- latency
- errors
- requests
x-ozone-aliases:
- S3
- PutObject
- GetObject
- S3 errors
- S3 slow
- S3 failures
- multipart upload
- S3 throughput
- s3g
x-ozone-groups:
  primary:
  - s3_gateway
  secondary:
  - om_metrics
  - rpc
  - jvm_metrics
x-ozone-not:
- term: sum of avg_time across gateways
  why: avg_time keeps its last value while idle and gateways differ in load
  instead: weight by rate of num_ops (see examples)
- term: per-gateway error ratios averaged
  why: ratios of different loads cannot be averaged
  instead: sum failures and totals first, then divide
- term: failure count as client-visible errors
  why: delete_key of a missing key and head_key 404 count as failures
  instead: read delete_key and head_key failure ratios with that in mind
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* S3 requests per second by operation (PutObject, GetObject, ...)
* S3 error rate, overall and per operation
* How slow is PutObject or GetObject (avg, p99)
* Upload and download throughput through the S3 Gateway
* Requests in flight per gateway
* Is S3 slowness in the gateway, OM or JVM

# Key metrics
Ops: PutObject = `create_key`, GetObject = `get_key`, HeadObject = `head_key`, DeleteObject = `delete_key`, ListObjects = `get_bucket`, ListBuckets = `list_s3_buckets`, multipart = `init_multipart_upload`, `create_multipart_key` (part), `complete_multipart_upload`.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Requests per second of an op | `s3_gateway_metrics_<op>_success` + `_failure` | [S3 Gateway operations](../metrics/s3_gateway.md) | `sum(rate(...[1m]))` of each, added |
| Error rate of an op | `s3_gateway_metrics_<op>_failure` over success+failure | same | divide after summing |
| Average latency (ns) | `s3_gateway_metrics_<op>_success_latency_ns_avg_time` | same | weight by `_num_ops` rate |
| p99 latency (ns) | `s3_gateway_metrics_<op>_success_latency_ns60s99th_percentile_time` | same | `max by (instance)`, never avg across gateways |
| Upload / download bytes | `s3_gateway_metrics_put_key_success_length`, `_get_key_success_length` | same | `sum(rate(...[1m]))`, unit Bps |
| In flight | `s3_gateway_metrics_pending_operations` | same | gauge, `max by (instance)` |
| OM load behind PutObject | `om_metrics_num_key_allocate`, `_fails` | [OM request counters](../metrics/om_metrics.md) | counter; `max` across OMs |
| OM RPC queue | `rpc_call_queue_length{component="om"}` | [Hadoop RPC server](../metrics/rpc.md) | gauge per OM |
| Gateway heap | `jvm_metrics_mem_heap_used_m{component="s3g"}` | [JVM](../metrics/jvm_metrics.md) | MiB gauge |

# Panels to build
* Requests per second per op (ops); error rate total and per op.
* Average and p99 latency per op (ns); upload and download throughput (Bps).
* In flight per gateway; gateway heap, OM RPC queue.

# Examples
* PutObject requests per second per gateway
```promql
sum by (instance) (rate(s3_gateway_metrics_create_key_success[1m])) + sum by (instance) (rate(s3_gateway_metrics_create_key_failure[1m]))
```
* PutObject error rate, summed across gateways first
```promql
sum(rate(s3_gateway_metrics_create_key_failure[5m])) / (sum(rate(s3_gateway_metrics_create_key_success[5m])) + sum(rate(s3_gateway_metrics_create_key_failure[5m])))
```
* GetObject average latency (ns), weighted across gateways
```promql
sum(rate(s3_gateway_metrics_get_key_success_latency_ns_num_ops[1m]) * s3_gateway_metrics_get_key_success_latency_ns_avg_time) / sum(rate(s3_gateway_metrics_get_key_success_latency_ns_num_ops[1m]))
```
* PutObject p99 latency (ns) per gateway
```promql
max by (instance) (s3_gateway_metrics_create_key_success_latency_ns60s99th_percentile_time)
```
* Upload bytes per second per gateway
```promql
sum by (instance) (rate(s3_gateway_metrics_put_key_success_length[1m]))
```

# Watch out
* Latency is nanoseconds here; Hadoop RPC metrics are ms. Do not mix units on one axis.
* `avg_time` keeps its last value while idle: a flat latency line on an idle cluster is not an incident.
* Gateway latency includes OM calls and body streaming. Error ratio is NaN when idle.
* CopyObject samples twice in `copy_key_metadata_latency_ns`; count it with `copy_object_success`.
* `put_key_success_length` also counts multipart part bytes.
* OM write-path counters such as `num_key_allocate` are updated on every OM: use `max`, never `sum`.

# See also
* [S3 Gateway operations](../metrics/s3_gateway.md) - every operation and its metrics
* [OM request counters](../metrics/om_metrics.md) - OM side counts per operation
* [Hadoop RPC server](../metrics/rpc.md) - OM queue and processing time
* [JVM memory, GC, threads, CPU](../metrics/jvm_metrics.md) - gateway heap
