---
type: Ozone Metric Group
title: Ratis gRPC log appender
description: Leader-to-follower AppendEntries latency, pending requests, replies, retries and snapshot installs for OM, SCM and DataNode Raft groups.
tags:
- ratis
- grpc
- follower
- latency
- replication
x-ozone-group: ratis_grpc
x-ozone-services:
- datanode
- om
- scm
x-ozone-prefixes:
- ratis_grpc_log_
x-ozone-aliases:
- AppendEntries
- append entries latency
- slow follower
- heartbeat latency
- Raft replication
- install snapshot
- inconsistency reply
- log appender
- Ratis retries
- leader to follower
- pending log requests
x-ozone-metrics: 19
x-ozone-review:
  reviewed: 19
  low_confidence: 4
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: average follower latency quantiles across nodes
  why: quantiles cannot be averaged
  instead: chart per instance and follower
- term: expect series on followers
  why: only the current leader updates these metrics
  instead: use max across instances and expect empty series on followers
- term: latency in nanoseconds
  why: exported in seconds
  instead: unit s
x-ozone-prefer:
- For the append work done inside the log on each node use ratis_log.
- For client request latency on the server use ratis_server.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

GrpcServerMetrics (GrpcLogAppender in Ratis 3.3.1) is updated on the Raft leader only and is reported by OM, SCM and DataNodes. For each follower it records the latency of AppendEntries calls, with a separate series for heartbeats, the number of requests still waiting for a reply, and the successful and inconsistent replies. The follower is identified in the metric name (a peer id such as om1, or a uuid); select it with a name regex. ratis_grpc_log_appender_num_* counters are per leader, not per follower. Latencies are summaries in seconds, with a _count series.

# Use for
* AppendEntries latency from the leader to each follower
* Detecting a slow or lagging follower from pending log requests
* Retries and install snapshot requests sent by the leader
* Replies that reported log inconsistency after a leader change

# Watch out
* Not: average follower latency quantiles across nodes. Why: quantiles cannot be averaged. Instead: chart per instance and follower.
* Not: expect series on followers. Why: only the current leader updates these metrics. Instead: use max across instances and expect empty series on followers.
* Not: latency in nanoseconds. Why: exported in seconds. Instead: unit s.
* Prefer: For the append work done inside the log on each node use ratis_log.
* Prefer: For client request latency on the server use ratis_server.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_grpc_log_appender_<peer>_latency` | quantiles | s | - | Ratis gRPC log appender: latency of AppendEntries calls from the leader to follower <peer>, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node and per follower only; never average quantiles across nodes. Use the matching _count series with rate() for call rate. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<peer>_latency_count` | counter | ops | - | Count of samples in the corresponding latency summary (number of AppendEntries calls timed). | rate() or increase() per leader and follower. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<peer>_latency_heartbeat` | quantiles | s | - | Ratis gRPC log appender: latency of AppendEntries heartbeat calls from the leader to follower <peer>, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node and per follower only; never average quantiles across nodes. Use the matching _count series with rate() for call rate. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<peer>_latency_heartbeat_count` | counter | ops | - | Count of samples in the corresponding latency summary (number of heartbeat AppendEntries calls timed). | rate() or increase() per leader and follower. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<peer>_pending_log_requests_count` | gauge | count | - | Number of AppendEntries requests sent to this follower and not yet answered (pending log queue size) on the leader. <peer> is the follower's peer id. | Plot as is per leader and follower. Sustained high values mean a slow follower. | reviewed | GrpcServerMetrics.java:127 |
| `ratis_grpc_log_appender_<peer>_success_reply_count` | counter | count | - | Number of successful non-heartbeat AppendEntries replies from this follower since start (kept in a Ratis counter, exposed as a gauge). <peer> is the follower's peer id. | Monotonic: use rate() or increase() even though typed gauge. | reviewed | GrpcServerMetrics.java:93 |
| `ratis_grpc_log_appender_<peer>_success_reply_count_heartbeat` | counter | count | - | Number of successful heartbeat AppendEntries replies from this follower since start (Ratis counter exposed as a gauge). <peer> is the follower's peer id. | Monotonic: use rate() or increase(). | reviewed | GrpcServerMetrics.java:93 |
| `ratis_grpc_log_appender_<uuid>_inconsistency_reply_count` | counter | count | - | Number of AppendEntries replies from this follower that reported log inconsistency, since start (Ratis counter exposed as a gauge). <uuid> is the follower id. | Monotonic: use rate() or increase(). Spikes follow leader changes or lagging followers. | reviewed | GrpcServerMetrics.java:110 |
| `ratis_grpc_log_appender_<uuid>_latency` | quantiles | s | - | Ratis gRPC log appender: latency of AppendEntries calls from the leader to follower <uuid>, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node and per follower only; never average quantiles across nodes. Use the matching _count series with rate() for call rate. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<uuid>_latency_count` | counter | ops | - | Count of samples in the corresponding latency summary (number of AppendEntries calls timed). | rate() or increase() per leader and follower. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<uuid>_latency_heartbeat` | quantiles | s | - | Ratis gRPC log appender: latency of AppendEntries heartbeat calls from the leader to follower <uuid>, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node and per follower only; never average quantiles across nodes. Use the matching _count series with rate() for call rate. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<uuid>_latency_heartbeat_count` | counter | ops | - | Count of samples in the corresponding latency summary (number of heartbeat AppendEntries calls timed). | rate() or increase() per leader and follower. | reviewed | GrpcServerMetrics.java:78 |
| `ratis_grpc_log_appender_<uuid>_pending_log_requests_count` | gauge | count | - | Number of AppendEntries requests sent to this follower and not yet answered (pending log queue size) on the leader. <uuid> is the follower's id (a uuid). | Plot as is per leader and follower. Sustained high values mean a slow follower. | reviewed | GrpcServerMetrics.java:127 |
| `ratis_grpc_log_appender_<uuid>_success_reply_count` | counter | count | - | Number of successful non-heartbeat AppendEntries replies from this follower since start (kept in a Ratis counter, exposed as a gauge). <uuid> is the follower's id (a uuid). | Monotonic: use rate() or increase() even though typed gauge. | reviewed | GrpcServerMetrics.java:93 |
| `ratis_grpc_log_appender_<uuid>_success_reply_count_heartbeat` | counter | count | - | Number of successful heartbeat AppendEntries replies from this follower since start (Ratis counter exposed as a gauge). <uuid> is the follower's id (a uuid). | Monotonic: use rate() or increase(). | reviewed | GrpcServerMetrics.java:93 |
| `ratis_grpc_log_appender_num_install_snapshot` | counter | count | - | Number of install snapshot requests the leader's gRPC log appenders sent to followers (Ratis counter exposed as a gauge). | Monotonic: use rate() or increase() per leader. | reviewed | GrpcServerMetrics.java:50-57 |
| `ratis_grpc_log_appender_num_requests` | counter | count | - | Number of non-heartbeat AppendEntries requests created by gRPC log appenders (Ratis counter exposed as a gauge). | Monotonic: use rate() or increase() per leader. | reviewed | GrpcServerMetrics.java:50-57 |
| `ratis_grpc_log_appender_num_requests_heartbeat` | counter | count | - | Number of heartbeat AppendEntries requests created by gRPC log appenders (Ratis counter exposed as a gauge). | Monotonic: use rate() or increase() per leader. | reviewed | GrpcServerMetrics.java:50-57 |
| `ratis_grpc_log_appender_num_retries` | counter | count | - | Number of AppendEntries requests the gRPC log appenders had to retry (Ratis counter exposed as a gauge). | Monotonic: use rate() or increase() per leader. | reviewed | GrpcServerMetrics.java:50-57 |

# Examples

* OM AppendEntries p99 latency per follower (unit `s`)

```promql
max by (instance, __name__) ({__name__=~"ratis_grpc_log_appender_.*_latency",component="om",quantile="0.99"})
```

* OM pending AppendEntries per follower (unit `short`)

```promql
max by (instance, __name__) ({__name__=~"ratis_grpc_log_appender_.*_pending_log_requests_count",component="om"})
```

* OM AppendEntries requests per second on the leader (unit `ops`)

```promql
sum by (instance) (rate(ratis_grpc_log_appender_num_requests{component="om"}[1m]))
```

* OM AppendEntries retries in 5 minutes (unit `short`)

```promql
sum by (instance) (increase(ratis_grpc_log_appender_num_retries{component="om"}[5m]))
```

# See also
* [Ratis log write path](ratis_log.md) - related group
* [Ratis server requests](ratis_server.md) - related group
* [Ratis leader election](ratis_leader.md) - related group
* [DataNode Ratis pipelines](../topics/datanode-ratis-pipelines.md) - topic
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic
