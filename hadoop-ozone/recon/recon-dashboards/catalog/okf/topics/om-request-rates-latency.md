---
type: Ozone Monitoring Topic
title: OM request rates and latency
description: Rate, latency and failures of Ozone Manager key, bucket and volume operations (create, lookup, list, delete, commit); reported by each OM.
tags:
- om
- requests
- latency
- keys
- failures
x-ozone-aliases:
- OM requests
- key create
- key commit
- key lookup
- key read
- key list
- key delete
- slow OM
- OM errors
- OM throughput
x-ozone-groups:
  primary:
  - om_metrics
  - om_performance
  secondary:
  - om_client
  - rpc
  - bucket_utilization
x-ozone-not:
- term: sum across OMs of write counters (num_key_commits, num_key_deletes, ...)
  why: every OM applies each Ratis log entry, so a sum triples the value
  instead: max(...) across OMs, or one OM
- term: rate() on *_avg_time
  why: it is a gauge that keeps its last value while idle
  instead: plot as is per OM; weight by rate of num_ops to combine OMs
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many key creates, commits, lookups, lists and deletes per second does the OM handle?
* How slow are key lookups, creates or deletes on the OM?
* Are OM key, bucket or volume operations failing?
* Is the OM RPC queue backing up?
* How many keys, buckets and volumes exist?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Key create, commit, delete rate | `om_metrics_num_key_allocate`, `_num_key_commits`, `_num_key_deletes` | [OM request counters](../metrics/om_metrics.md) | `max(rate(...[1m]))` (write path) |
| Key lookup, list rate | `om_metrics_num_key_lookup`, `_num_key_lists` | [OM request counters](../metrics/om_metrics.md) | `sum by (instance) (rate(...[1m]))` (reads) |
| Failures | `om_metrics_num_key_commit_fails`, `_num_key_allocate_fails`, `_num_key_lookup_fails`, `_num_bucket_create_fails` | [OM request counters](../metrics/om_metrics.md) | `rate()`; `max` for writes, `sum` for reads |
| Bucket, volume operations | `om_metrics_num_bucket_creates`, `_num_volume_creates` | [OM request counters](../metrics/om_metrics.md) | `max(rate())` |
| Counts of keys, buckets, volumes | `om_metrics_num_keys`, `_num_buckets`, `_num_volumes` | [OM request counters](../metrics/om_metrics.md) | `max(...)`, never sum |
| Lookup, createKey, deleteKey, listKeys latency | `om_performance_metrics_lookup_latency_ns`, `_create_key_success_latency_ns`, `_delete_key_success_latency_ns`, `_list_keys_latency_ns` (+ `_avg_time`, `_num_ops`) | [OM request latency breakdown](../metrics/om_performance.md) | `max by (instance) (..._avg_time)`, `ns` |
| Ratis cost of writes | `om_performance_metrics_submit_to_ratis_latency_ns`, `_validate_and_update_cache_latency_ns` | [OM request latency breakdown](../metrics/om_performance.md) | submit_to_ratis (receiving OM only): weighted avg, `sum(rate(num_ops))`; validate_and_update_cache (every OM): `max(rate(num_ops))` |
| Requests per type, in flight | `om_client_protocol_counter`, `om_client_protocol_time`, `om_client_protocol_concurrency` | [OM client protocol and client latency](../metrics/om_client.md) | by `type`; concurrency `max by (instance)`, not rate |
| RPC queue and processing | `rpc_rpc_queue_time_avg_time`, `rpc_rpc_processing_time_avg_time`, `rpc_call_queue_length` | [Hadoop RPC server](../metrics/rpc.md) | `{component="om"}` |
| Biggest buckets, quota | `bucket_utilization_metrics_bucket_used_bytes` | [Bucket quota and usage](../metrics/bucket_utilization.md) | `topk(10, max by (volumename, bucketname) (...))` |

# Panels to build
* Operation rates and failures (`ops`), latency per OM (`ns`), RPC queue time (`ms`), keys/buckets/volumes (stat), top buckets (`bytes`).

# Examples
* Key commits per second
```promql
max(rate(om_metrics_num_key_commits[1m]))
```
* Key lookups per second per OM
```promql
sum by (instance) (rate(om_metrics_num_key_lookup[1m]))
```
* Key commit failures per second
```promql
max(rate(om_metrics_num_key_commit_fails[5m]))
```
* Lookup latency per OM
```promql
max by (instance) (om_performance_metrics_lookup_latency_ns_avg_time)
```
* Ratis submit latency weighted across OMs
```promql
sum(rate(om_performance_metrics_submit_to_ratis_latency_ns_num_ops[5m]) * om_performance_metrics_submit_to_ratis_latency_ns_avg_time) / sum(rate(om_performance_metrics_submit_to_ratis_latency_ns_num_ops[5m]))
```

# Watch out
* Write counters are applied on every OM: `max`, not `sum`. Read counters count only on the serving OM: `sum` is right.
* `num_<op>` counts requests received, failures included. `num_key_ops` already contains the per-operation counters.
* `om_performance_metrics_list_keys_ops_per_sec` is keys returned per second by the last call, not a call rate. Use `rate(om_performance_metrics_list_keys_latency_ns_num_ops[1m])`.
* Idle: flat counters and stuck `avg_time` are normal. `_ns` is nanoseconds, `rpc_*` times are milliseconds.

# See also
* [OM locks and caches](om-locks-caches.md) - lock wait inside request handling
* [OM HA and Ratis](om-ha-ratis.md) - Ratis lag behind write latency
