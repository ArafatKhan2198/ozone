---
type: Ozone Metric Group
title: DataNode volume health counts
description: Number of healthy and failed data and metadata volumes on each DataNode, reported by the DataNode volume sets.
tags:
- datanode
- volume
- health
- failure
x-ozone-group: volume_health
x-ozone-services:
- datanode
x-ozone-prefixes:
- volume_health_metrics_
x-ozone-aliases:
- failed disk
- failed volume
- bad disk
- disk failure
- volume failure
- healthy volumes
- dead disk
- metadata volume
- DataNode disk health
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 6
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: use this group to find which disk failed
  why: series are per DataNode volume set, not per disk
  instead: use volume_info per storagedirectory or the DataNode log
x-ozone-prefer:
- For per-disk space and rejected writes use volume_info; for disk IO latency use volume_io.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: VolumeHealthMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeHealthMetrics.java
  title: VolumeHealthMetrics.java
- id: MutableVolumeSet
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/MutableVolumeSet.java
  title: MutableVolumeSet.java
---

# Overview

VolumeHealthMetrics is created by MutableVolumeSet for each volume set of a DataNode: one for the data volumes (volume type DATA_VOLUME, metric names with data_volume) and one for the metadata volumes (META_VOLUME, names with meta_volume). It counts healthy and failed volumes and their total; the values change when a volume is marked failed, for example by the volume checker. It has no per-disk labels, only one series per DataNode and volume set.

# Use for
* Alert on any failed data volume on a DataNode
* Healthy versus total volumes per DataNode
* Cluster-wide number of failed disks

# Watch out
* Not: use this group to find which disk failed. Why: series are per DataNode volume set, not per disk. Instead: use volume_info per storagedirectory or the DataNode log.
* Prefer: For per-disk space and rejected writes use volume_info; for disk IO latency use volume_io.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `volume_health_metrics_data_volume_num_failed_volumes` | gauge | count | - | Number of failed data volumes on the datanode. Instance is the datanode data volume set (volume type DATA_VOLUME in the source name). | Plot as is per node; alert when above 0. Sum across nodes for a cluster total. | reviewed | VolumeHealthMetrics.java:46 |
| `volume_health_metrics_data_volume_num_healthy_volumes` | gauge | count | - | Number of healthy data volumes on the datanode. Instance is the datanode data volume set (volume type DATA_VOLUME in the source name). | Plot as is per node; sum across nodes for a cluster total. | reviewed | VolumeHealthMetrics.java:44 |
| `volume_health_metrics_data_volume_total_volumes` | gauge | count | - | Healthy plus failed data volumes on the datanode. Instance is the datanode data volume set (volume type DATA_VOLUME in the source name). | Plot as is per node; compare with num_failed_volumes. | reviewed | VolumeHealthMetrics.java:105 |
| `volume_health_metrics_meta_volume_num_failed_volumes` | gauge | count | - | Number of failed metadata volumes on the datanode. Instance is the datanode metadata volume set (volume type META_VOLUME in the source name). | Plot as is per node; alert when above 0. Sum across nodes for a cluster total. | reviewed | VolumeHealthMetrics.java:46 |
| `volume_health_metrics_meta_volume_num_healthy_volumes` | gauge | count | - | Number of healthy metadata volumes on the datanode. Instance is the datanode metadata volume set (volume type META_VOLUME in the source name). | Plot as is per node; sum across nodes for a cluster total. | reviewed | VolumeHealthMetrics.java:44 |
| `volume_health_metrics_meta_volume_total_volumes` | gauge | count | - | Healthy plus failed metadata volumes on the datanode. Instance is the datanode metadata volume set (volume type META_VOLUME in the source name). | Plot as is per node; compare with num_failed_volumes. | reviewed | VolumeHealthMetrics.java:105 |

# Examples

* Failed data volumes per DataNode (unit `short`)

```promql
max by (instance) (volume_health_metrics_data_volume_num_failed_volumes)
```

* Healthy data volumes in the cluster (unit `short`)

```promql
sum(volume_health_metrics_data_volume_num_healthy_volumes)
```

* Failed metadata volumes per DataNode (unit `short`)

```promql
max by (instance) (volume_health_metrics_meta_volume_num_failed_volumes)
```

# See also
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode disk read and write IO](volume_io.md) - related group
* [DataNode volume scanner iterations](background_volume.md) - related group
* [DataNode total Ozone storage](datanode_storage.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [VolumeHealthMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeHealthMetrics.java)
* [MutableVolumeSet.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/MutableVolumeSet.java)
