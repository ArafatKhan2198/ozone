---
type: Ozone Metric Group
title: DataNode volume space and limits
description: Per-disk capacity, used, available and reserved space, min-free-space limits, rejected writes and scan counts for each DataNode HDDS volume, reported by the DataNode.
tags:
- datanode
- volume
- disk
- capacity
- space
x-ozone-group: volume_info
x-ozone-services:
- datanode
x-ozone-prefixes:
- volume_info_metrics_
x-ozone-aliases:
- disk usage
- disk full
- volume capacity
- free space
- reserved space
- min free space
- DISK_OUT_OF_SPACE
- rejected writes
- hdds volume
- storagedirectory
- non-ozone used
- disk space DataNode
x-ozone-metrics: 22
x-ozone-review:
  reviewed: 22
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum num_*_requests_* counters as the number of failed client writes
  why: container create checks are counted per volume tested, so one create can count on several volumes
  instead: use them as a trend and alert on any increase
- term: filesystem_available as space Ozone can still use
  why: it is the raw OS free space and ignores reserved space and committed bytes
  instead: ozone_available, and compare with hard_min_free_space
- term: hard-coded metric names for a different mount point
  why: the volume path is part of the metric name
  instead: check the names present in Prometheus first and group by the storagedirectory label
x-ozone-prefer:
- For the number of failed or healthy disks use volume_health; for per-DataNode totals across all disks use datanode_storage.
- For disk read and write throughput and latency use volume_io.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: VolumeInfoMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeInfoMetrics.java
  title: VolumeInfoMetrics.java
- id: HddsVolume
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/HddsVolume.java
  title: HddsVolume.java
- id: VolumeInfoMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeInfoMetrics.java
  title: VolumeInfoMetrics.java
- id: ContainerUtils
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerUtils.java
  title: ContainerUtils.java
- id: AvailableSpaceFilter
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/AvailableSpaceFilter.java
  title: AvailableSpaceFilter.java
- id: StorageVolumeChecker
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/StorageVolumeChecker.java
  title: StorageVolumeChecker.java
---

# Overview

VolumeInfoMetrics, created for each HddsVolume (hence one set of series per DataNode disk), publishes space figures read at snapshot time from the volume usage object, plus counters bumped by AvailableSpaceFilter (container create checks), ContainerUtils (write space checks), HddsVolume and StorageVolumeChecker (scans). The middle part of every metric name comes from the volume root path with slashes turned into underscores, so a DataNode whose volumes are mounted elsewhere has differently named metrics. Split per disk with the storagedirectory label. The ozone_* figures are after reserved-space adjustment; the filesystem_* figures are the raw OS view and include non-Ozone data.

# Use for
* Per-disk and per-DataNode Ozone used, available and capacity
* Which volumes are full or near the hard min-free-space limit
* Write and container-create rejections caused by lack of space
* Non-Ozone usage compared with the reserved space
* Volume scan frequency and compaction time of the container DB

# Watch out
* Not: sum num_*_requests_* counters as the number of failed client writes. Why: container create checks are counted per volume tested, so one create can count on several volumes. Instead: use them as a trend and alert on any increase.
* Not: filesystem_available as space Ozone can still use. Why: it is the raw OS free space and ignores reserved space and committed bytes. Instead: ozone_available, and compare with hard_min_free_space.
* Not: hard-coded metric names for a different mount point. Why: the volume path is part of the metric name. Instead: check the names present in Prometheus first and group by the storagedirectory label.
* Prefer: For the number of failed or healthy disks use volume_health; for per-DataNode totals across all disks use datanode_storage.
* Prefer: For disk read and write throughput and latency use volume_io.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `volume_info_metrics_data_hdds_available_space_insufficient` | gauge | bool | - | 1 when the datanode volume cannot take more writes (available space is below the hard min-free-space threshold, or below committed bytes plus that threshold); 0 otherwise. The instance part 'data_hdds' is the volume root path (/data/hdds) with slashes turned into underscores; one series per volume. Set by the periodic volume check. | Plot as is, or max across volumes/nodes to alert on any full volume. Do not rate(). | reviewed | HddsVolume.java:415 |
| `volume_info_metrics_data_hdds_committed` | gauge | bytes | - | Bytes committed (pre-allocated for containers being written) on the volume, from HddsVolume.getCommittedBytes(). Read at snapshot time. | Plot as is per volume, or sum across volumes of a node. Do not rate(). | reviewed | VolumeInfoMetrics.java:154 |
| `volume_info_metrics_data_hdds_containers` | gauge | count | - | Number of containers on the volume, from HddsVolume.getContainers(). Read at snapshot time. | Plot as is per volume; sum across volumes or nodes for totals. Do not rate(). | reviewed | VolumeInfoMetrics.java:190 |
| `volume_info_metrics_data_hdds_db_compact_latency` | rate | ns | avg_time, num_ops | Time taken by RocksDB compaction on the volume's container DB (compactionIfNeeded), measured with the monotonic clock in nanoseconds. One sample per compaction run. | num_ops: rate()/increase() for compaction count. avg_time is a gauge in ns that keeps its old value while idle; never rate() it, weight by the num_ops rate across nodes. | reviewed | HddsVolume.java:698 |
| `volume_info_metrics_data_hdds_filesystem_available` | gauge | bytes | - | Free bytes on the local filesystem of the volume, as reported by the OS (real usage, not adjusted for Ozone reserved space). | Plot as is per volume; sum across volumes/nodes for cluster totals. Do not rate(). | reviewed | VolumeInfoMetrics.java:258 |
| `volume_info_metrics_data_hdds_filesystem_capacity` | gauge | bytes | - | Total bytes of the local filesystem holding the volume, as reported by the OS. | Plot as is per volume; sum across volumes/nodes. Do not rate(). | reviewed | VolumeInfoMetrics.java:258 |
| `volume_info_metrics_data_hdds_filesystem_used` | gauge | bytes | - | Used bytes on the local filesystem of the volume, computed as filesystem capacity minus filesystem available. Includes non-Ozone data. | Plot as is per volume, or as a ratio to filesystem_capacity. Do not rate(). | reviewed | VolumeInfoMetrics.java:260 |
| `volume_info_metrics_data_hdds_hard_min_free_space` | gauge | bytes | - | Hard minimum free space in bytes the datanode keeps on the volume. Writes and container creates that would go below it are rejected. Derived from the hard-limit percent or min-free-space settings and the Ozone capacity. | Plot as is per volume, next to ozone_available. Do not rate(). | reviewed | VolumeInfoMetrics.java:262 |
| `volume_info_metrics_data_hdds_layout_version` | gauge | other | - | Layout version of the datanode volume storage, from HddsVolume.getLayoutVersion(). Read at snapshot time. | Plot as is or use for equality checks across volumes; not useful for rate() or sums. | reviewed | VolumeInfoMetrics.java:139 |
| `volume_info_metrics_data_hdds_min_free_space` | gauge | bytes | - | Soft minimum free space in bytes on the volume, the value reported to SCM so it avoids placing new containers when usable space falls below it. Derived from the min-free-space percent or size settings and the Ozone capacity. | Plot as is per volume, next to ozone_available. Do not rate(). | reviewed | VolumeInfoMetrics.java:261 |
| `volume_info_metrics_data_hdds_non_ozone_used` | gauge | bytes | - | Bytes on the volume's filesystem used by non-Ozone data, computed as filesystem used minus Ozone used (VolumeUsage.getOtherUsed). | Plot as is per volume. Compare with reserved to see if non-Ozone usage exceeds the reservation. Do not rate(). | reviewed | VolumeInfoMetrics.java:263 |
| `volume_info_metrics_data_hdds_num_container_create_requests_in_soft_band_min_free_space` | counter | count | - | Count of container create volume-selection checks that passed the hard limit but where usable space at the reported (soft) threshold was not above the required size. The create is still allowed. | rate() or increase() per volume/node; sum across nodes. Counted in the volume filter, so one create request can count on several volumes it is tested against. | reviewed | AvailableSpaceFilter.java:58 |
| `volume_info_metrics_data_hdds_num_container_create_requests_rejected_hard_min_free_space` | counter | count | - | Count of container create volume-selection checks where the volume was rejected because available space (after committed bytes and the hard min-free spare) was not above the required size. | rate() or increase() per volume/node; sum across nodes. A volume is tested per create, so one create can count on several volumes. | reviewed | AvailableSpaceFilter.java:56 |
| `volume_info_metrics_data_hdds_num_scans` | counter | count | - | Number of times the volume was scanned by the volume scanner; incremented in HddsVolume at the start of a scan. | rate() or increase() per volume; sum across nodes. | reviewed | HddsVolume.java:283 |
| `volume_info_metrics_data_hdds_num_scans_skipped` | counter | count | - | Number of volume scans skipped by StorageVolumeChecker for this volume. | rate() or increase() per volume; sum across nodes. | reviewed | StorageVolumeChecker.java:246 |
| `volume_info_metrics_data_hdds_num_write_requests_in_soft_band_min_free_space` | counter | count | - | Count of write space checks that passed the hard limit but where available space minus the reported (soft) spare was below the requested size. The write is still allowed. | rate() or increase() per volume/node; sum across nodes. | reviewed | ContainerUtils.java:388 |
| `volume_info_metrics_data_hdds_num_write_requests_rejected_hard_min_free_space` | counter | count | - | Count of write requests rejected with DISK_OUT_OF_SPACE because available space minus the hard min-free spare was below the requested size. | rate() or increase() per volume/node; alert on any non-zero increase. Sum across nodes. | reviewed | ContainerUtils.java:378 |
| `volume_info_metrics_data_hdds_ozone_available` | gauge | bytes | - | Bytes available to Ozone on the volume after reserved space adjustment (usage.getAvailable()). | Plot as is per volume; sum across volumes/nodes for cluster free space. Do not rate(). | reviewed | VolumeInfoMetrics.java:255 |
| `volume_info_metrics_data_hdds_ozone_capacity` | gauge | bytes | - | Ozone usable capacity of the volume in bytes, after subtracting reserved space. | Plot as is per volume; sum across volumes/nodes. Use used/capacity for utilization. Do not rate(). | reviewed | VolumeInfoMetrics.java:254 |
| `volume_info_metrics_data_hdds_ozone_used` | gauge | bytes | - | Bytes used by Ozone data on the volume (usage.getUsedSpace()). | Plot as is per volume; sum across volumes/nodes. Do not rate(). | reviewed | VolumeInfoMetrics.java:256 |
| `volume_info_metrics_data_hdds_reserved` | gauge | bytes | - | Bytes reserved on the volume for non-Ozone use (configured reserved space), from volumeUsage.getReservedInBytes(). | Plot as is per volume. Do not rate(). | reviewed | VolumeInfoMetrics.java:257 |
| `volume_info_metrics_data_hdds_reserved_crosses_limit` | gauge | bool | - | 1 when non-Ozone used space on the volume exceeds the configured reserved space; 0 otherwise (also 0 when no space is reserved). Set by the periodic volume check. | Plot as is, or max across volumes/nodes to alert. Do not rate(). | reviewed | HddsVolume.java:426 |

# Examples

* Ozone used share per volume (unit `percentunit`)

```promql
max by (instance, storagedirectory) (volume_info_metrics_data_hdds_ozone_used / volume_info_metrics_data_hdds_ozone_capacity)
```

* Ozone available space per DataNode (unit `bytes`)

```promql
sum by (instance) (volume_info_metrics_data_hdds_ozone_available)
```

* Writes rejected for lack of space (unit `short`)

```promql
sum by (instance) (increase(volume_info_metrics_data_hdds_num_write_requests_rejected_hard_min_free_space[5m]))
```

* Volumes that cannot take more writes (unit `short`)

```promql
max by (instance, storagedirectory) (volume_info_metrics_data_hdds_available_space_insufficient)
```

# See also
* [DataNode volume health counts](volume_health.md) - related group
* [DataNode disk read and write IO](volume_io.md) - related group
* [DataNode total Ozone storage](datanode_storage.md) - related group
* [DataNode container data scanner](container_data.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [VolumeInfoMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeInfoMetrics.java)
* [HddsVolume.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/HddsVolume.java)
* [VolumeInfoMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeInfoMetrics.java)
* [ContainerUtils.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/helpers/ContainerUtils.java)
* [AvailableSpaceFilter.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/AvailableSpaceFilter.java)
* [StorageVolumeChecker.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/StorageVolumeChecker.java)
