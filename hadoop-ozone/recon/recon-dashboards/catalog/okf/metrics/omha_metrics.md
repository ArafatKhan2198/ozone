---
type: Ozone Metric Group
title: OM HA leader state
description: Shows which Ozone Manager is currently the Ratis leader; one 0/1 value per OM, reported by each OM.
tags:
- om
- ha
- leader
- ratis
x-ozone-group: omha_metrics
x-ozone-services:
- om
x-ozone-prefixes:
- omha_metrics_ozone_
x-ozone-aliases:
- OM leader
- who is the leader
- OM failover
- OM HA status
- Ratis leader
- leader changes
- OM leadership
- split brain
- no leader
x-ozone-metrics: 1
x-ozone-review:
  reviewed: 1
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-prefer:
- For Ratis election counts and leader details of the OM ring use ratis_server and ratis_leader.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OMHAMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ha/OMHAMetrics.java
  title: OMHAMetrics.java
---

# Overview

OMHAMetrics, registered by the OM HA code, reports ozone_manager_ha_leader_state as 1 when this OM is the Ratis leader (LEADER_AND_READY or LEADER_AND_NOT_READY) and 0 otherwise. It is computed at scrape time. The label nodeid holds the OM node id.

# Use for
* Which OM is the leader now
* Alert when the number of leaders is not exactly 1
* Leader changes over time (failover history)

# Watch out
* Prefer: For Ratis election counts and leader details of the OM ring use ratis_server and ratis_leader.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `omha_metrics_ozone_manager_ha_leader_state` | gauge | bool | - | 1 if this OM is Ratis leader (LEADER_AND_READY or LEADER_AND_NOT_READY), else 0. Computed at scrape time. Tag NodeId holds the OM node id. | Plot as is; sum across OMs should be 1 in a healthy HA cluster. Alert on sum != 1. | reviewed | OMHAMetrics.java:82 |

# Examples

* OM leader (1 = leader) (unit `short`)

```promql
max by (nodeid) (omha_metrics_ozone_manager_ha_leader_state)
```

* Number of OM leaders (should be 1) (unit `short`)

```promql
sum(omha_metrics_ozone_manager_ha_leader_state)
```

# See also
* [Ratis server requests](ratis_server.md) - related group
* [Ratis leader election](ratis_leader.md) - related group
* [SCM HA leader state](scmha_metrics.md) - related group
* [OM HA, leader and Ratis health](../topics/om-ha-ratis.md) - topic

# Sources

* [OMHAMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ha/OMHAMetrics.java)
