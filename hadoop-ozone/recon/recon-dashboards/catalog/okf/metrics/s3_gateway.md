---
type: Ozone Metric Group
title: S3 Gateway operations
description: Per-operation success and failure counts, latencies and byte totals of S3 API requests (PutObject, GetObject, ListBuckets, multipart upload, tagging, ACL), reported by each S3 Gateway.
tags:
- s3
- gateway
- latency
- errors
- requests
x-ozone-group: s3_gateway
x-ozone-services:
- s3g
x-ozone-prefixes:
- s3_gateway_client_
- s3_gateway_metrics_
x-ozone-aliases:
- S3 requests per second
- S3 error rate
- S3 latency
- PutObject
- GetObject
- HeadObject
- DeleteObject
- ListBuckets
- ListObjects
- multipart upload
- CopyObject
- s3g
x-ozone-metrics: 165
x-ozone-review:
  reviewed: 165
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: failure counts as a client-visible error
  why: DeleteObject of a missing key and HeadObject 404 count as failures although the client may treat them as normal
  instead: read delete_key and head_key failure ratios with that in mind
- term: num_ops of copy_key_metadata_latency_ns as the CopyObject count
  why: CopyObject records two samples per request
  instead: copy_object_success and copy_object_failure (both also include UploadPartCopy)
- term: put_key_success_length as PutObject-only bytes
  why: multipart part bytes are added before the part is committed
  instead: treat it as upload bytes through the gateway
- term: averaging avg_time across gateways
  why: avg_time keeps its last value while idle and gateways differ in load
  instead: weight by rate of num_ops
x-ozone-prefer:
- For OM-side time spent on the same requests use om_metrics; this group is measured at the S3 Gateway and includes the Ozone client and body streaming.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: S3GatewayMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/metrics/S3GatewayMetrics.java
  title: S3GatewayMetrics.java
- id: PerformanceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ozone/util/PerformanceMetrics.java
  title: PerformanceMetrics.java
- id: ObjectEndpoint
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpoint.java
  title: ObjectEndpoint.java
- id: ObjectEndpointStreaming
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpointStreaming.java
  title: ObjectEndpointStreaming.java
- id: PendingOperationsListener
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/PendingOperationsListener.java
  title: PendingOperationsListener.java
- id: ObjectEndpoint-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpoint.java
  title: ObjectEndpoint.java
- id: S3GatewayVersionMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/metrics/S3GatewayVersionMetrics.java
  title: S3GatewayVersionMetrics.java
---

# Overview

S3GatewayMetrics, updated by the S3 Gateway endpoints (ObjectEndpoint, BucketEndpoint, RootEndpoint, ObjectAclHandler and the tagging handlers), keeps for each S3 operation a success counter, a failure counter and one latency stat per outcome (<op>_success_latency_ns, <op>_failure_latency_ns, each exporting num_ops, avg_time and i_min/i_max). Operation names follow the Ozone names: create_key is PutObject, get_key is GetObject, head_key is HeadObject, delete_key is DeleteObject, get_bucket is ListObjects, list_s3_buckets is ListBuckets, create_multipart_key is UploadPart (UploadPartCopy is counted under copy_object, not create_multipart_key). Every S3 Gateway reports its own values, so sum across instances for the cluster. Latency runs from request start to the stats update, and for GetObject it includes streaming the body. Besides the per-operation rows there are byte totals (get_key_success_length, put_key_success_length, copy_object_success_length), list_key_count, three internal metadata latencies and the gauge pending_operations (requests in flight). HeadBucket has only a success counter, no failure counter. PutObjectAcl success and its success latency never update because the operation is not implemented, so every PutObjectAcl call is a failure.

# Use for
* S3 requests per second by operation and per gateway
* S3 error rate overall and per operation
* Average latency of one S3 operation, for example GetObject or PutObject
* S3 upload and download throughput in bytes per second
* Requests in flight per gateway

# Watch out
* Not: failure counts as a client-visible error. Why: DeleteObject of a missing key and HeadObject 404 count as failures although the client may treat them as normal. Instead: read delete_key and head_key failure ratios with that in mind.
* Not: num_ops of copy_key_metadata_latency_ns as the CopyObject count. Why: CopyObject records two samples per request. Instead: copy_object_success and copy_object_failure (both also include UploadPartCopy).
* Not: put_key_success_length as PutObject-only bytes. Why: multipart part bytes are added before the part is committed. Instead: treat it as upload bytes through the gateway.
* Not: averaging avg_time across gateways. Why: avg_time keeps its last value while idle and gateways differ in load. Instead: weight by rate of num_ops.
* Prefer: For OM-side time spent on the same requests use om_metrics; this group is measured at the S3 Gateway and includes the Ozone client and body streaming.

# Metrics

Metric names are `s3_gateway_metrics_<operation>_<column>`. Meaning (example for `abort_multipart_upload`):
* `s3_gateway_metrics_<operation>_success` and `_failure`: Total abort multipart upload requests that completed successfully since the gateway started. Incremented in the updateAbortMultipartUploadSuccessStats call.
* `..._success_latency_ns` and `..._failure_latency_ns`: Latency in nanoseconds of each abort multipart upload request that succeeded, measured from request start to the stats update. One sample per such request; exposes num_ops, avg_time, min/max and 60s percentiles.

| Operation | Success | Failure | Success latency | Failure latency |
|---|---|---|---|---|
| `abort_multipart_upload` | yes | yes | yes | yes |
| `complete_multipart_upload` | yes | yes | yes | yes |
| `copy_object` | yes | yes | yes | yes |
| `create_bucket` | yes | yes | yes | yes |
| `create_key` | yes | yes | yes | yes |
| `create_multipart_key` | yes | yes | yes | yes |
| `delete_bucket` | yes | yes | yes | yes |
| `delete_bucket_tagging` | yes | yes | yes | yes |
| `delete_key` | yes | yes | yes | yes |
| `delete_object_tagging` | yes | yes | yes | yes |
| `get_acl` | yes | yes | yes | yes |
| `get_bucket` | yes | yes | yes | yes |
| `get_bucket_tagging` | yes | yes | yes | yes |
| `get_key` | yes | yes | yes | yes |
| `get_object_attributes` | yes | yes | yes | yes |
| `get_object_tagging` | yes | yes | yes | yes |
| `head_bucket` | yes | - | yes | - |
| `head_key` | yes | yes | yes | yes |
| `init_multipart_upload` | yes | yes | yes | yes |
| `list_multipart_uploads` | yes | yes | yes | yes |
| `list_parts` | yes | yes | yes | yes |
| `list_s3_buckets` | yes | yes | yes | yes |
| `put_acl` | yes | yes | yes | yes |
| `put_bucket_tagging` | yes | yes | yes | yes |
| `put_object_acl` | yes | yes | yes | yes |
| `put_object_tagging` | yes | yes | yes | yes |

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `s3_gateway_client_version` | gauge | other | - | Serialized int of the client-protocol version (ClientVersion.CURRENT) this S3 Gateway instance runs. Constant for the life of the process. | Plot as is per instance; use it to see mixed versions during a rolling upgrade, e.g. count by (value) or max/min across instances. | reviewed | S3GatewayVersionMetrics.java:67 |
| `s3_gateway_metrics_copy_key_metadata_latency_ns` | rate | ns | avg_time, i_max_time, i_min_time, num_ops, percentiles 60s: 50,75,90,95,99 | Latency in nanoseconds from request start until the copy source is open and the destination key is opened, for CopyObject and UploadPartCopy. CopyObject records two samples per request, UploadPartCopy one, so num_ops is not a request count. Success paths only; failed copies that fail earlier add no sample. | Rate of requests: rate(<base>_num_ops[5m]). Typical latency: per-node 60s percentile gauges (plot as is, never average across nodes) or avg_time weighted by the num_ops rate. Never rate() avg_time. | reviewed | S3GatewayMetrics.java |
| `s3_gateway_metrics_copy_key_metadata_latency_ns60s_num_ops` | gauge | count | - | Number of samples that fell in the last 60 second quantile window of s3_gateway_metrics_copy_key_metadata_latency_ns. It is a gauge from MutableQuantiles, not a lifetime counter. | Plot as is per node. It is the weight behind the 60s percentile gauges. Never rate() it; use the counter num_ops of the same base for rates. | reviewed | S3GatewayMetrics.java |
| `s3_gateway_metrics_copy_object_success_length` | counter | bytes | - | Total bytes copied by successful CopyObject and UploadPartCopy requests, added after the copy completes (before the final commit/response). | rate(...[5m]) for copy throughput bytes/s; sum across gateways. May slightly exceed bytes of copies counted in copy_object_success, since bytes are added before commit. | reviewed | S3GatewayMetrics.java:698 |
| `s3_gateway_metrics_get_key_metadata_latency_ns` | rate | ns | avg_time, i_max_time, i_min_time, num_ops, percentiles 60s: 50,75,90,95,99 | Latency in nanoseconds from GET object request start until key metadata is looked up and the response headers are built, before the body is streamed. Recorded only on the success path (including 304/412 conditional responses); failed GETs add no sample. Sampled via PerformanceMetrics (num_ops, avg, min/max, 60s percentiles). | Rate of requests: rate(<base>_num_ops[5m]). Typical latency: per-node 60s percentile gauges (plot as is, never average across nodes) or avg_time weighted by the num_ops rate. Never rate() avg_time. | reviewed | S3GatewayMetrics.java |
| `s3_gateway_metrics_get_key_metadata_latency_ns60s_num_ops` | gauge | count | - | Number of samples that fell in the last 60 second quantile window of s3_gateway_metrics_get_key_metadata_latency_ns. It is a gauge from MutableQuantiles, not a lifetime counter. | Plot as is per node. It is the weight behind the 60s percentile gauges. Never rate() it; use the counter num_ops of the same base for rates. | reviewed | S3GatewayMetrics.java |
| `s3_gateway_metrics_get_key_success_length` | counter | bytes | - | Total bytes streamed to clients by get object requests that completed the copy of the body (including ranged reads). Added after the body is fully written, once per request. | rate(...[5m]) for download throughput bytes/s; sum across gateways. Counts only fully streamed bytes, so aborted downloads add nothing. | reviewed | S3GatewayMetrics.java:706 |
| `s3_gateway_metrics_list_key_count` | counter | count | - | Total number of keys and common prefixes returned by get bucket (list objects) responses, added once per listing. | rate(...[5m]) for entries listed per second; divide by rate of get_bucket_success for average page size. | reviewed | S3GatewayMetrics.java:549 |
| `s3_gateway_metrics_pending_operations` | gauge | count | - | Number of S3 requests currently in flight on this gateway. Incremented when Jersey matches a request and decremented when the request finishes, including failures and streaming responses. Requests rejected before matching are not counted. | Plot as is per gateway; sum or max across gateways. Do not rate() it. | reviewed | PendingOperationsListener.java:50 |
| `s3_gateway_metrics_put_key_metadata_latency_ns` | rate | ns | avg_time, i_max_time, i_min_time, num_ops, percentiles 60s: 50,75,90,95,99 | Time in nanoseconds for the metadata part of a put-key request: for directory-style keys (trailing slash) the createDirectory call, and for normal puts and multipart part uploads (also streaming) the time from request start until the OM key is opened/created, measured by updatePutKeyMetadataStats. Exposes num_ops, avg/min/max and 60s quantiles of the sampled nanoseconds. | rate() on num_ops; avg_time is a gauge, never rate() it, weight by num_ops rate across gateways. Quantiles are per gateway only; never average them across nodes. | reviewed | S3GatewayMetrics.java:261 |
| `s3_gateway_metrics_put_key_metadata_latency_ns60s_num_ops` | gauge | count | - | Number of samples in the 60 second quantile window of s3_gateway_metrics_put_key_metadata_latency_ns. Companion gauge of the MutableQuantiles for that latency; it is a window count, not a running total. | Plot as is per gateway, or use it to judge whether the 60s percentiles are based on enough samples. Do not rate() it. | reviewed | PerformanceMetrics.java:58 |
| `s3_gateway_metrics_put_key_success_length` | counter | bytes | - | Total bytes written by successful PutObject-style uploads (put key and multipart part uploads) through this gateway since start. For multipart part uploads the bytes are added before the part is committed, so a failed commit can still be counted. | rate() for write throughput in bytes/s; sum across gateways. | reviewed | ObjectEndpoint.java:342 |

# Examples

* S3 requests per second by operation (PutObject, GetObject, HeadObject, DeleteObject, ListObjects, ListBuckets) (unit `ops`)

```promql
label_replace(sum(rate(s3_gateway_metrics_create_key_success[1m])) + sum(rate(s3_gateway_metrics_create_key_failure[1m])), "operation", "PutObject", "", "") or label_replace(sum(rate(s3_gateway_metrics_get_key_success[1m])) + sum(rate(s3_gateway_metrics_get_key_failure[1m])), "operation", "GetObject", "", "") or label_replace(sum(rate(s3_gateway_metrics_head_key_success[1m])) + sum(rate(s3_gateway_metrics_head_key_failure[1m])), "operation", "HeadObject", "", "") or label_replace(sum(rate(s3_gateway_metrics_delete_key_success[1m])) + sum(rate(s3_gateway_metrics_delete_key_failure[1m])), "operation", "DeleteObject", "", "") or label_replace(sum(rate(s3_gateway_metrics_get_bucket_success[1m])) + sum(rate(s3_gateway_metrics_get_bucket_failure[1m])), "operation", "ListObjects", "", "") or label_replace(sum(rate(s3_gateway_metrics_list_s3_buckets_success[1m])) + sum(rate(s3_gateway_metrics_list_s3_buckets_failure[1m])), "operation", "ListBuckets", "", "")
```

* S3 error rate for the main object and bucket operations (unit `percentunit`)

```promql
(sum(rate(s3_gateway_metrics_create_key_failure[5m])) + sum(rate(s3_gateway_metrics_get_key_failure[5m])) + sum(rate(s3_gateway_metrics_head_key_failure[5m])) + sum(rate(s3_gateway_metrics_delete_key_failure[5m])) + sum(rate(s3_gateway_metrics_get_bucket_failure[5m])) + sum(rate(s3_gateway_metrics_list_s3_buckets_failure[5m]))) / ((sum(rate(s3_gateway_metrics_create_key_success[5m])) + sum(rate(s3_gateway_metrics_get_key_success[5m])) + sum(rate(s3_gateway_metrics_head_key_success[5m])) + sum(rate(s3_gateway_metrics_delete_key_success[5m])) + sum(rate(s3_gateway_metrics_get_bucket_success[5m])) + sum(rate(s3_gateway_metrics_list_s3_buckets_success[5m]))) + (sum(rate(s3_gateway_metrics_create_key_failure[5m])) + sum(rate(s3_gateway_metrics_get_key_failure[5m])) + sum(rate(s3_gateway_metrics_head_key_failure[5m])) + sum(rate(s3_gateway_metrics_delete_key_failure[5m])) + sum(rate(s3_gateway_metrics_get_bucket_failure[5m])) + sum(rate(s3_gateway_metrics_list_s3_buckets_failure[5m]))))
```

* GetObject average latency, weighted across gateways (unit `ns`)

```promql
sum(rate(s3_gateway_metrics_get_key_success_latency_ns_num_ops[1m]) * s3_gateway_metrics_get_key_success_latency_ns_avg_time) / sum(rate(s3_gateway_metrics_get_key_success_latency_ns_num_ops[1m]))
```

* S3 download and upload bytes per second (unit `Bps`)

```promql
label_replace(sum(rate(s3_gateway_metrics_get_key_success_length[1m])), "direction", "download", "", "") or label_replace(sum(rate(s3_gateway_metrics_put_key_success_length[1m])), "direction", "upload", "", "")
```

# See also
* [OM request counters](om_metrics.md) - related group
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [S3 Gateway request rate, errors and latency](../topics/s3-gateway-requests.md) - topic

# Sources

* [S3GatewayMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/metrics/S3GatewayMetrics.java)
* [PerformanceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/common/src/main/java/org/apache/hadoop/ozone/util/PerformanceMetrics.java)
* [ObjectEndpoint.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpoint.java)
* [ObjectEndpointStreaming.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpointStreaming.java)
* [PendingOperationsListener.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/PendingOperationsListener.java)
* [ObjectEndpoint.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/endpoint/ObjectEndpoint.java)
* [S3GatewayVersionMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/s3gateway/src/main/java/org/apache/hadoop/ozone/s3/metrics/S3GatewayVersionMetrics.java)
