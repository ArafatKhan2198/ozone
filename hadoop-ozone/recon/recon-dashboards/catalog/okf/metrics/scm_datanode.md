---
type: Ozone Metric Group
title: SCM datanode protocol RPC
description: Rate, mean latency and concurrency of datanode to SCM calls (GetVersion, Register, SendHeartbeat) by message type, reported by SCM.
tags:
- scm
- datanode
- rpc
- heartbeat
- latency
x-ozone-group: scm_datanode
x-ozone-services:
- scm
x-ozone-prefixes:
- scm_datanode_protocol_
x-ozone-aliases:
- datanode heartbeat rpc
- SCMDatanodeProtocol
- register datanode
- datanode to SCM
- SCM RPC by type
- sendHeartbeat
- protocol counter
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: scm_datanode_protocol_time raw value
  why: it is a growing sum of milliseconds
  instead: rate(time) / rate(counter) by type
- term: rate() on scm_datanode_protocol_concurrency
  why: it goes up and down, it is a gauge
  instead: plot it as is or max_over_time
x-ozone-prefer:
- For heartbeats and reports processed or failed use scm_node; for client and admin RPCs use scm_container.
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
- id: SCMDatanodeProtocolServer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMDatanodeProtocolServer.java
  title: SCMDatanodeProtocolServer.java
---

# Overview

SCMDatanodeProtocolServer registers a ProtocolMessageMetrics for SCMDatanodeProtocol. It exposes one counter series, one
total-time series (milliseconds, Time.monotonicNow) and one concurrency gauge, with the message type in the type label.

# Use for
* Datanode to SCM call rate by message type
* Mean latency of datanode calls to SCM by type
* Requests in flight on the datanode protocol

# Watch out
* Not: scm_datanode_protocol_time raw value. Why: it is a growing sum of milliseconds. Instead: rate(time) / rate(counter) by type.
* Not: rate() on scm_datanode_protocol_concurrency. Why: it goes up and down, it is a gauge. Instead: plot it as is or max_over_time.
* Prefer: For heartbeats and reports processed or failed use scm_node; for client and admin RPCs use scm_container.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_datanode_protocol_concurrency` | gauge | count | - | Number of requests being processed right now by SCMDatanodeProtocol (datanode to SCM). Reported through addCounter but the value goes up and down, so it is a gauge. | Plot as is, or max_over_time. Do not rate(). | reviewed | SCMDatanodeProtocolServer.java:506 |
| `scm_datanode_protocol_counter` | counter | ops | - | Number of calls handled for SCMDatanodeProtocol (datanode to SCM), one series per message type (label type). | rate() or increase(), by type label. Sum across type for the total. | reviewed | SCMDatanodeProtocolServer.java:506 |
| `scm_datanode_protocol_time` | counter | ms | - | Sum of call durations for SCMDatanodeProtocol (datanode to SCM), one series per message type. Measured with Time.monotonicNow(), so milliseconds. | rate(time)/rate(counter) by type gives mean latency in ms over the window. Do not plot raw. | reviewed | SCMDatanodeProtocolServer.java:506 |

# Examples

* Datanode calls per second by type (unit `ops`)

```promql
sum by (type) (rate(scm_datanode_protocol_counter[1m]))
```

* Mean call latency by type (unit `ms`)

```promql
sum by (type) (rate(scm_datanode_protocol_time[5m])) / sum by (type) (rate(scm_datanode_protocol_counter[5m]))
```

* Requests in flight per SCM (unit `short`)

```promql
max by (instance) (scm_datanode_protocol_concurrency)
```

# See also
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [SCM block deletion and block RPC](scm_block.md) - related group
* [SCM datanode health and decommission](../topics/scm-node-health-decommission.md) - topic

# Sources

* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
* [SCMDatanodeProtocolServer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMDatanodeProtocolServer.java)
