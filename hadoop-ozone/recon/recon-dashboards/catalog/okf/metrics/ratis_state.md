---
type: Ozone Metric Group
title: Ratis state machine apply
description: Applied and apply-completed Raft log index and takeSnapshot time for the Ratis state machine on OM, SCM and DataNodes.
tags:
- ratis
- state-machine
- apply
- snapshot
- raft
x-ozone-group: ratis_state
x-ozone-services:
- datanode
- om
- scm
x-ozone-prefixes:
- ratis_state_machine_
x-ozone-aliases:
- applied index
- apply lag
- apply completed index
- state machine lag
- takeSnapshot
- Raft snapshot
- log apply
- state machine apply
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on appliedIndex
  why: it is a gauge
  instead: deriv() or delta() for apply speed
- term: sum the indexes across nodes
  why: each node has its own log index
  instead: chart per instance or max by (instance)
- term: takeSnapshot quantiles averaged across nodes
  why: quantiles cannot be averaged
  instead: chart per instance
x-ozone-prefer:
- For commit index known per peer use ratis_server.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

StateMachineMetrics in the Ratis server (Ratis 3.3.1) is reported by OM, SCM and DataNodes. appliedIndex is the last Raft log index the state machine started applying, applyCompletedIndex the last it finished, and takeSnapshot times the state machine snapshot calls. The takeSnapshot summary is in seconds and has a _count series.

# Use for
* Apply progress per node and gap between nodes (apply lag)
* Gap between started and completed applies on one node
* How often snapshots are taken and how long they take

# Watch out
* Not: rate() on appliedIndex. Why: it is a gauge. Instead: deriv() or delta() for apply speed.
* Not: sum the indexes across nodes. Why: each node has its own log index. Instead: chart per instance or max by (instance).
* Not: takeSnapshot quantiles averaged across nodes. Why: quantiles cannot be averaged. Instead: chart per instance.
* Prefer: For commit index known per peer use ratis_server.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_state_machine_appliedIndex` | gauge | other | - | Raft log index last applied (started) by the state machine on this server. | Plot as is per node. Compare nodes to see apply lag; deriv() or delta() gives apply speed (it is a gauge, not a counter). | reviewed | StateMachineMetrics.java:61 |
| `ratis_state_machine_applyCompletedIndex` | gauge | other | - | Raft log index up to which the state machine has completed applying transactions. | Plot as is per node; compare with appliedIndex. | reviewed | StateMachineMetrics.java:39 |
| `ratis_state_machine_takeSnapshot` | quantiles | s | - | Time taken by state machine takeSnapshot calls, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node only; never average quantiles across nodes. | reviewed | StateMachineMetrics.java:55 |
| `ratis_state_machine_takeSnapshot_count` | counter | ops | - | Number of state machine snapshots taken (samples of the takeSnapshot summary). | increase() per node. | reviewed | StateMachineMetrics.java:55 |

# Examples

* OM applied Raft index per node (unit `short`)

```promql
max by (instance) (ratis_state_machine_appliedIndex{component="om"})
```

* OM entries started but not yet completed (unit `short`)

```promql
max by (instance) (ratis_state_machine_appliedIndex{component="om"} - ratis_state_machine_applyCompletedIndex{component="om"})
```

* OM snapshots taken in the last hour (unit `short`)

```promql
sum by (instance) (increase(ratis_state_machine_takeSnapshot_count{component="om"}[1h]))
```

# See also
* [Ratis server requests](ratis_server.md) - related group
* [Ratis log write path](ratis_log.md) - related group
* [Ratis leader election](ratis_leader.md) - related group
* [DataNode Ratis pipelines](../topics/datanode-ratis-pipelines.md) - topic
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
