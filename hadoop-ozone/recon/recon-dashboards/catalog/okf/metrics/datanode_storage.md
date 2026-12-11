---
type: Ozone Metric Group
title: DataNode total Ozone storage
description: Ozone capacity, used space and used percentage summed over all data volumes of each DataNode, reported by the DataNode.
tags:
- datanode
- storage
- capacity
- usage
x-ozone-group: datanode_storage
x-ozone-services:
- datanode
x-ozone-prefixes:
- datanode_storage_metrics_
x-ozone-aliases:
- datanode capacity
- datanode used space
- node usage percent
- fullest datanode
- cluster capacity
- disk usage per node
- ozone used percentage
- storage report
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: avg of ozone_used_percentage across DataNodes
  why: nodes have different capacity
  instead: sum(ozone_used) / sum(ozone_capacity)
x-ozone-prefer:
- For per-disk figures, available space and limits use volume_info; for the SCM view of node storage use scm_node.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: DatanodeStorageMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/DatanodeStorageMetrics.java
  title: DatanodeStorageMetrics.java
---

# Overview

DatanodeStorageMetrics computes, at each snapshot from the latest volume reports, the sum over all data volumes of usable capacity (after reserved space) and Ozone used space (scmUsed) for one DataNode, and the used percentage 100 * used / capacity (0 when capacity is 0). One series per DataNode, no per-disk split.

# Use for
* Used and capacity per DataNode
* Fullest DataNodes by used percentage
* Cluster used and capacity totals from DataNode figures
* Cluster used percentage

# Watch out
* Not: avg of ozone_used_percentage across DataNodes. Why: nodes have different capacity. Instead: sum(ozone_used) / sum(ozone_capacity).
* Prefer: For per-disk figures, available space and limits use volume_info; for the SCM view of node storage use scm_node.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `datanode_storage_metrics_ozone_capacity` | gauge | bytes | - | Gauge: sum of usable capacity over all datanode data volumes in bytes, after reserved-space adjustment. Computed at each snapshot from the latest volume reports. | Plot as is per datanode; sum across datanodes for cluster capacity. Never rate(). | reviewed | DatanodeStorageMetrics.java:47 |
| `datanode_storage_metrics_ozone_used` | gauge | bytes | - | Gauge: sum of Ozone used space (scmUsed) over all datanode data volumes in bytes. | Plot as is per datanode; sum across datanodes for cluster usage. Never rate(). | reviewed | DatanodeStorageMetrics.java:50 |
| `datanode_storage_metrics_ozone_used_percentage` | gauge | percent | - | Gauge: 100 * OzoneUsed / OzoneCapacity for the datanode, 0 when capacity is 0. Range 0-100. | Plot per datanode or max across nodes to find the fullest. Do not average percentages across nodes with different capacity; compute sum(used)/sum(capacity) instead. | reviewed | DatanodeStorageMetrics.java:53 |

# Examples

* Used percentage per DataNode (unit `percent`)

```promql
max by (instance) (datanode_storage_metrics_ozone_used_percentage)
```

* Cluster Ozone used share (unit `percentunit`)

```promql
sum(datanode_storage_metrics_ozone_used) / sum(datanode_storage_metrics_ozone_capacity)
```

* Ozone used per DataNode (unit `bytes`)

```promql
max by (instance) (datanode_storage_metrics_ozone_used)
```

# See also
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode volume health counts](volume_health.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [DatanodeStorageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/DatanodeStorageMetrics.java)
