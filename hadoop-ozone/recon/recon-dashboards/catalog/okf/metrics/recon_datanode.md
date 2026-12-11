---
type: Ozone Metric Group
title: Recon datanode protocol
description: Count, duration and in-flight number of datanode protocol messages (register, heartbeat, GetVersion) that DataNodes send to Recon; reported by Recon.
tags:
- recon
- datanode
- heartbeat
- protocol
x-ozone-group: recon_datanode
x-ozone-services:
- recon
x-ozone-prefixes:
- recon_datanode_protocol_
x-ozone-aliases:
- Recon heartbeat
- datanode heartbeat to Recon
- Register
- SendHeartbeat
- GetVersion
- datanode protocol
- Recon datanode requests
- ReconDatanodeProtocolServer
- in-flight requests
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on recon_datanode_protocol_concurrency
  why: it is exported as a counter but goes up and down
  instead: plot as is
- term: recon_datanode_protocol_time as an average
  why: it is a running sum of durations in ms
  instead: rate(time) / rate(counter) by type
x-ozone-prefer:
- For the same protocol seen by SCM use scm_datanode; this group is only the Recon side.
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
- id: ReconDatanodeProtocolServer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/scm/ReconDatanodeProtocolServer.java
  title: ReconDatanodeProtocolServer.java
---

# Overview

ProtocolMessageMetrics, registered by ReconDatanodeProtocolServer, counts the messages DataNodes send to Recon, with one series per message type label: the number handled, the summed duration in milliseconds, and a gauge-like concurrency of requests being processed right now. Mean latency per message type is the rate of the time sum divided by the rate of the count. Only Recon reports it.

# Use for
* DataNode heartbeat rate arriving at Recon
* Mean handling time per message type
* Requests in flight at Recon right now

# Watch out
* Not: rate() on recon_datanode_protocol_concurrency. Why: it is exported as a counter but goes up and down. Instead: plot as is.
* Not: recon_datanode_protocol_time as an average. Why: it is a running sum of durations in ms. Instead: rate(time) / rate(counter) by type.
* Prefer: For the same protocol seen by SCM use scm_datanode; this group is only the Recon side.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `recon_datanode_protocol_concurrency` | gauge | count | - | Number of datanode protocol requests being processed by Recon at the moment, from an in-flight counter. Emitted as a counter by the registration though it goes up and down. | Plot as is; do not use rate() despite the counter type (value rises and falls). | reviewed | ProtocolMessageMetrics.java |
| `recon_datanode_protocol_counter` | counter | ops | - | Number of datanode protocol messages handled by Recon, labeled by the message type tag. | rate() by the type label. | reviewed | ProtocolMessageMetrics.java |
| `recon_datanode_protocol_time` | counter | ms | - | Sum of the durations of handled datanode protocol messages, per message type label. Duration comes from Time.monotonicNow, so milliseconds. | rate(time)/rate(counter) by type gives mean latency in ms. | reviewed | ProtocolMessageMetrics.java |

# Examples

* Datanode messages per second by type (unit `ops`)

```promql
sum by (type) (rate(recon_datanode_protocol_counter[1m]))
```

* Mean handling time per message type (unit `ms`)

```promql
sum by (type) (rate(recon_datanode_protocol_time[5m])) / sum by (type) (rate(recon_datanode_protocol_counter[5m]))
```

* Datanode requests in flight (unit `short`)

```promql
max(recon_datanode_protocol_concurrency)
```

# See also
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [SCM and Recon event queue](event_queue.md) - related group
* [SCM and Recon event queue backlog](../topics/event-queues.md) - topic
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic

# Sources

* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
* [ReconDatanodeProtocolServer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/scm/ReconDatanodeProtocolServer.java)
