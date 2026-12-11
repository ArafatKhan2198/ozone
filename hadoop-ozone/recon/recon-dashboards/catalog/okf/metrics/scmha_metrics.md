---
type: Ozone Metric Group
title: SCM HA leader state
description: Single gauge per SCM saying whether it is the Ratis leader (1) or a follower (0), used to spot SCM failover; reported by every SCM.
tags:
- scm
- ha
- ratis
- leader
- failover
x-ozone-group: scmha_metrics
x-ozone-services:
- scm
x-ozone-prefixes:
- scmha_metrics_scmha_
x-ozone-aliases:
- SCM leader
- SCM failover
- leader election
- is leader
- SCM HA
- follower
- leader changes
- who is the leader
x-ozone-metrics: 1
x-ozone-review:
  reviewed: 1
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum(changes(scmha_metrics_scmha_leader_state))
  why: one failover flips two SCMs (old leader 1 to 0, new leader 0 to 1), so the sum counts it twice
  instead: max(changes(...))
x-ozone-prefer:
- For OM leader state use omha_metrics; for Ratis election counts use ratis_leader. This page is SCM only.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SCMHAMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/ha/SCMHAMetrics.java
  title: SCMHAMetrics.java
---

# Overview

SCMHAMetrics reports scmha_leader_state, evaluated at each read from scmContext.isLeader() and tagged with the SCM node ID
in the nodeid label. The sum across SCMs should be 1 in a healthy HA cluster. Use it to find which SCM runs the leader-only
services (replication manager, block deleting service) and to mark failovers.

# Use for
* Which SCM is the leader
* Failover detection with changes()
* Checking that exactly one leader exists

# Watch out
* Not: sum(changes(scmha_metrics_scmha_leader_state)). Why: one failover flips two SCMs (old leader 1 to 0, new leader 0 to 1), so the sum counts it twice. Instead: max(changes(...)).
* Prefer: For OM leader state use omha_metrics; for Ratis election counts use ratis_leader. This page is SCM only.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scmha_metrics_scmha_leader_state` | gauge | bool | - | 1 when this SCM is the leader, 0 when follower, evaluated at each read (scmContext.isLeader()). Tagged with the SCM node ID. | Plot as is per node; sum() should be 1 across SCMs. changes() detects failovers. | reviewed | SCMHAMetrics.java:76 |

# Examples

* SCM leader state (unit `short`)

```promql
max by (instance) (scmha_metrics_scmha_leader_state)
```

* Number of SCM leaders (unit `short`)

```promql
sum(scmha_metrics_scmha_leader_state)
```

* Leader changes in the last hour (unit `short`)

```promql
max(changes(scmha_metrics_scmha_leader_state[1h]))
```

# See also
* [SCM block allocation and key delete latency](scm_performance.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM safe mode progress](safe_mode.md) - related group

# Sources

* [SCMHAMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/ha/SCMHAMetrics.java)
