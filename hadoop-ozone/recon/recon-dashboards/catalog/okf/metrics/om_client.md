---
type: Ozone Metric Group
title: OM client protocol and client latency
description: OM request counts and durations per request type as seen by the OM server, plus client-side OM RPC latency measured in client processes such as the S3 Gateway.
tags:
- om
- client
- rpc
- latency
- request
x-ozone-group: om_client
x-ozone-services:
- om
- s3g
x-ozone-prefixes:
- om_client_metrics_
- om_client_protocol_
x-ozone-aliases:
- OM request type
- OM RPC by type
- ServiceList latency
- client side OM latency
- OM concurrency
- in flight requests
- OmClientProtocol
- S3 gateway to OM latency
- requests per type
- OM call duration
x-ozone-metrics: 5
x-ozone-review:
  reviewed: 5
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on om_client_protocol_concurrency
  why: Prometheus types it counter but it is an instantaneous value that goes up and down
  instead: plot as is, max by (instance)
- term: average the 60s percentile gauges of om_client_metrics across clients
  why: percentiles cannot be averaged
  instead: chart per instance, or max by (instance)
- term: rate() on the 60s_num_ops keys
  why: they are window sizes that reset on rollover
  instead: plot as is, or use as a weight
x-ozone-prefer:
- For per-step latency inside the OM (ACL, DB read, Ratis) use om_performance.
- For OM RPC queue and processing time use rpc; for operation success and failure counters use om_metrics.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ProtocolMessageMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java
  title: ProtocolMessageMetrics.java
- id: OmClientMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/common/src/main/java/org/apache/hadoop/ozone/om/OmClientMetrics.java
  title: OmClientMetrics.java
---

# Overview

Two sources share this group. om_client_protocol_counter, om_client_protocol_time and om_client_protocol_concurrency come from ProtocolMessageMetrics registered by OzoneManager as OmClientProtocol: they count and time every OM client request per request type (label type) on the OM that serves it, and track requests in flight. om_client_metrics_* come from OmClientMetrics, updated in the client JVM (S3 Gateway, shell, Freon) by OzoneManagerProtocolClientSideTranslatorPB, and hold one latency family per OM request type, built when the type is first called; they do not exist on the OM. Each family has num_ops and avg_time, per interval min and max, and 60 second percentile gauges with a window sample count.

# Use for
* OM requests per second by request type
* Mean OM server time per request type
* Number of OM requests in flight
* Latency of OM calls as seen by a client such as the S3 Gateway

# Watch out
* Not: rate() on om_client_protocol_concurrency. Why: Prometheus types it counter but it is an instantaneous value that goes up and down. Instead: plot as is, max by (instance).
* Not: average the 60s percentile gauges of om_client_metrics across clients. Why: percentiles cannot be averaged. Instead: chart per instance, or max by (instance).
* Not: rate() on the 60s_num_ops keys. Why: they are window sizes that reset on rollover. Instead: plot as is, or use as a weight.
* Prefer: For per-step latency inside the OM (ACL, DB read, Ratis) use om_performance.
* Prefer: For OM RPC queue and processing time use rpc; for operation success and failure counters use om_metrics.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `om_client_metrics_service_list_latency_ns` | quantiles | ns | avg_time, i_max_time, i_min_time, num_ops, percentiles 60s: 50,75,90,95,99 | Client-side latency in nanoseconds of the OM ServiceList RPC, measured in OzoneManagerProtocolClientSideTranslatorPB:409 via addLatency. The name is built at run time as <Type>LatencyNs, one family per OM request type. Created lazily on first call. PerformanceMetrics: num_ops, avg_time, i_min/i_max_time and 60s quantiles. | num_ops: rate(). avg_time: plot per client process, never rate(). Percentile gauges (60s50th..60s99th) per client only, never average across clients. Present only in client JVMs (S3 Gateway, shell, etc.), not OM. | reviewed | OmClientMetrics.java:102 |
| `om_client_metrics_service_list_latency_ns60s_num_ops` | gauge | count | - | Number of samples in the last completed 60 second quantile window of ServiceList client latency (MutableQuantiles previousCount, reset every rollover; name built at run time). Percentile intervals come from OMClientConfig, 60s is the one in this catalog. | Plot as is per client; it is a window size, not a cumulative total. Use as weight, not rate(). | reviewed | OmClientMetrics.java:102 |
| `om_client_protocol_concurrency` | gauge | count | - | Number of OM client protocol requests being processed at the moment (AtomicInteger incremented in measure() and decremented on completion). Exposed through addCounter, so Prometheus types it as counter, but it goes up and down. | Plot as is, do not use rate(). Prometheus type says counter but the value is an instantaneous gauge; use max or sum across OMs. | reviewed | ProtocolMessageMetrics.java:100 |
| `om_client_protocol_counter` | counter | ops | - | Number of OM client protocol calls per request type (label type), cumulative since OM start. Registered in OzoneManager.java:815 as OmClientProtocol. | rate() or increase(), grouped by type; sum across OMs. | reviewed | ProtocolMessageMetrics.java:96 |
| `om_client_protocol_time` | counter | ms | - | Sum of durations of OM client protocol calls per request type (label type), cumulative. Duration uses Time.monotonicNow, so milliseconds. | rate(time)/rate(counter) gives mean ms per call by type; sum across OMs before dividing. | reviewed | ProtocolMessageMetrics.java:97 |

# Examples

* OM requests per second by type (unit `ops`)

```promql
sum by (type) (rate(om_client_protocol_counter[1m]))
```

* Mean OM server time per call by type (unit `ms`)

```promql
sum by (type) (rate(om_client_protocol_time[5m])) / sum by (type) (rate(om_client_protocol_counter[5m]))
```

* OM requests in flight per OM (unit `short`)

```promql
max by (instance) (om_client_protocol_concurrency)
```

* ServiceList client latency p99 per client (unit `ns`)

```promql
max by (instance) (om_client_metrics_service_list_latency_ns60s99th_percentile_time)
```

# See also
* [OM request latency breakdown](om_performance.md) - related group
* [OM request counters](om_metrics.md) - related group
* [Hadoop RPC server](rpc.md) - related group
* [S3 Gateway operations](s3_gateway.md) - related group
* [OM request rates and latency](../topics/om-request-rates-latency.md) - topic

# Sources

* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
* [OmClientMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/common/src/main/java/org/apache/hadoop/ozone/om/OmClientMetrics.java)
