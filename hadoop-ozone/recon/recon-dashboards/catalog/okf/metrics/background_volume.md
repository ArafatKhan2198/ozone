---
type: Ozone Metric Group
title: DataNode volume scanner iterations
description: Counts of background volume scanner iterations and volumes scanned on each DataNode, to check that periodic volume health checks run.
tags:
- datanode
- scanner
- volume
- background
x-ozone-group: background_volume
x-ozone-services:
- datanode
x-ozone-prefixes:
- background_volume_scanner_
x-ozone-aliases:
- volume scanner
- background volume scan
- disk scan
- volume check
- scan iterations
- skipped scan
- disk health check
- StorageVolumeChecker
x-ozone-metrics: 5
x-ozone-review:
  reviewed: 5
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: treat a rising iteration count as healthy disks
  why: it only counts how often the scanner ran
  instead: volume_health for failed volumes
x-ozone-prefer:
- For scans of container data and metadata use container_data and container_metadata; for the per-volume scan counter of the volume checker use volume_info (num_scans).
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: StorageVolumeChecker
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/StorageVolumeChecker.java
  title: StorageVolumeChecker.java
- id: BackgroundVolumeScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/BackgroundVolumeScannerMetrics.java
  title: BackgroundVolumeScannerMetrics.java
---

# Overview

BackgroundVolumeScannerMetrics is updated by the DataNode background volume scanner. Each iteration adds the number of data and metadata volumes handed to the scanner; iterations skipped because the minimum gap since the last one has not passed are counted separately. It shows whether the scan loop is running, not whether the volumes are healthy. One series per DataNode, no volume label.

# Use for
* Confirm that volume scans run on every DataNode
* Detect scans being triggered faster than the configured gap
* Number of volumes scanned in the latest iteration

# Watch out
* Not: treat a rising iteration count as healthy disks. Why: it only counts how often the scanner ran. Instead: volume_health for failed volumes.
* Prefer: For scans of container data and metadata use container_data and container_metadata; for the per-volume scan counter of the volume checker use volume_info (num_scans).

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `background_volume_scanner_metrics_num_data_volume_scans` | counter | count | - | Total data volumes handed to the background volume scanner since the datanode started. Each iteration adds the number of data volumes in the volume set. | rate() or increase() per datanode; sum across datanodes for a cluster total. | reviewed | BackgroundVolumeScannerMetrics.java:43 |
| `background_volume_scanner_metrics_num_iterations_skipped` | counter | count | - | Scanner iterations skipped because the minimum gap since the previous iteration had not passed. | increase() over the dashboard range per datanode. A steady rise means the scan trigger is firing faster than the configured minimum gap. | reviewed | BackgroundVolumeScannerMetrics.java:50 |
| `background_volume_scanner_metrics_num_metadata_volume_scans` | counter | count | - | Total metadata volumes handed to the background volume scanner since the datanode started. Each iteration adds the number of metadata volumes in the volume set. | rate() or increase() per datanode; sum across datanodes for a cluster total. | reviewed | BackgroundVolumeScannerMetrics.java:46 |
| `background_volume_scanner_metrics_num_scan_iterations` | counter | count | - | Number of volume scanner iterations completed since the datanode started. Incremented at the end of each non-skipped iteration. | rate() or increase() per datanode. | reviewed | BackgroundVolumeScannerMetrics.java:40 |
| `background_volume_scanner_metrics_num_volumes_scanned_in_last_iteration` | gauge | count | - | Number of volumes (all registered volume sets) checked in the most recent scanner iteration. Overwritten each iteration. | Plot as is per datanode, or max/avg across datanodes. Do not rate(). | reviewed | BackgroundVolumeScannerMetrics.java:37 |

# Examples

* Scan iterations per hour (unit `short`)

```promql
increase(background_volume_scanner_metrics_num_scan_iterations[1h])
```

* Skipped iterations per hour (unit `short`)

```promql
increase(background_volume_scanner_metrics_num_iterations_skipped[1h])
```

* Volumes scanned in the last iteration (unit `short`)

```promql
max by (instance) (background_volume_scanner_metrics_num_volumes_scanned_in_last_iteration)
```

# See also
* [DataNode volume health counts](volume_health.md) - related group
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode container data scanner](container_data.md) - related group
* [DataNode container metadata scanner](container_metadata.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [StorageVolumeChecker.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/StorageVolumeChecker.java)
* [BackgroundVolumeScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/BackgroundVolumeScannerMetrics.java)
