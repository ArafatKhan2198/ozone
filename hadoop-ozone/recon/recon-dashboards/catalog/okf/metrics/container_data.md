---
type: Ozone Metric Group
title: DataNode container data scanner
description: Progress and findings of the background container data scanner (checksum scan of block data) on each DataNode volume, reported by the DataNode.
tags:
- datanode
- scanner
- container
- corruption
x-ozone-group: container_data
x-ozone-services:
- datanode
x-ozone-prefixes:
- container_data_scanner_
x-ozone-aliases:
- data scanner
- container scrub
- checksum scan
- background scanner
- unhealthy container
- corrupt container
- bitrot
- container data scan
- scan throttle
- scan bandwidth
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: avg_time of num_bytes_scanned as a time
  why: the sampled value is a byte count, the name is misleading
  instead: read it as bytes per throttle call
- term: plot num_un_healthy_containers raw
  why: it is reset to 0 at the end of each iteration
  instead: max_over_time over the dashboard range
- term: rate() on num_scan_iterations for pass frequency
  why: passes are rare, the rate is tiny
  instead: increase() over an hour or more
x-ozone-prefer:
- For the metadata-only scanner use container_metadata; for per-command GetBlock or ReadChunk activity use storage_container.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: AbstractBackgroundContainerScanner
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractBackgroundContainerScanner.java
  title: AbstractBackgroundContainerScanner.java
- id: AbstractContainerScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java
  title: AbstractContainerScannerMetrics.java
- id: ContainerScanHelper
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java
  title: ContainerScanHelper.java
- id: BackgroundContainerDataScanner
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/BackgroundContainerDataScanner.java
  title: BackgroundContainerDataScanner.java
- id: ContainerDataScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerDataScannerMetrics.java
  title: ContainerDataScannerMetrics.java
---

# Overview

ContainerDataScannerMetrics is updated by one background scanner thread per DataNode volume (storagedirectory label). num_containers_scanned and num_un_healthy_containers are gauges that are reset to 0 when an iteration ends, so they saw-tooth. num_scan_iterations is a counter of completed passes. num_bytes_scanned is a MutableRate whose sample is a byte count: one sample per throttled read, so num_ops is the number of read calls and avg_time is mean bytes per call.

# Use for
* Whether the data scanner completes passes on every DataNode
* Containers newly marked unhealthy by the scanner
* Approximate scan read bandwidth per DataNode

# Watch out
* Not: avg_time of num_bytes_scanned as a time. Why: the sampled value is a byte count, the name is misleading. Instead: read it as bytes per throttle call.
* Not: plot num_un_healthy_containers raw. Why: it is reset to 0 at the end of each iteration. Instead: max_over_time over the dashboard range.
* Not: rate() on num_scan_iterations for pass frequency. Why: passes are rare, the rate is tiny. Instead: increase() over an hour or more.
* Prefer: For the metadata-only scanner use container_metadata; for per-command GetBlock or ReadChunk activity use storage_container.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_data_scanner_metrics_num_bytes_scanned` | rate | bytes | avg_time, num_ops | MutableRate whose sampled value is a byte count, not a time. One sample is added each time the background data scanner throttler is asked to throttle a read of N bytes. num_ops is the number of throttle calls; avg_time is the mean bytes per call in the last interval (the name avg_time is misleading). One instance per volume (record ContainerDataScannerMetrics-<volume>). | Use rate(..._num_ops) for scan read-call frequency. avg_time is bytes per call, a gauge; do not rate() it. Approximate scan bandwidth only as rate(num_ops) * avg_time per volume; there is no exact byte total series. | reviewed | ContainerDataScannerMetrics.java:37 |
| `container_data_scanner_metrics_num_containers_scanned` | gauge | count | - | Gauge: containers fully scanned (not transient failures) in the current scanner iteration. Reset to 0 when the iteration ends, so it saw-tooths. Per volume (one scanner per volume). | Plot as is per datanode/volume; sum across volumes for a node. Value is only meaningful mid-iteration; use num_scan_iterations to see iteration completion. Do not rate(). | reviewed | AbstractContainerScannerMetrics.java:38 |
| `container_data_scanner_metrics_num_scan_iterations` | counter | count | - | Counter: completed full passes of the data scanner over its volume since datanode restart. Not incremented for paused or interrupted iterations. | increase() over the window to count completed passes; rate() is tiny. Per volume, sum for a node. | reviewed | AbstractContainerScannerMetrics.java:42 |
| `container_data_scanner_metrics_num_un_healthy_containers` | gauge | count | - | Gauge: containers newly marked unhealthy by the data scanner in the current iteration (only counted if not already unhealthy). Reset to 0 at the end of each iteration. | Plot as is, or max over time; sum across volumes/nodes. It drops to 0 each iteration, so use max_over_time to catch findings; do not rate(). | reviewed | AbstractContainerScannerMetrics.java:40 |

# Examples

* Completed data scan passes per hour (unit `short`)

```promql
sum by (instance) (increase(container_data_scanner_metrics_num_scan_iterations[1h]))
```

* Newly unhealthy containers found (unit `short`)

```promql
sum by (instance) (max_over_time(container_data_scanner_metrics_num_un_healthy_containers[1h]))
```

* Approximate scan bandwidth (unit `Bps`)

```promql
sum by (instance) (rate(container_data_scanner_metrics_num_bytes_scanned_num_ops[1m]) * container_data_scanner_metrics_num_bytes_scanned_avg_time)
```

# See also
* [DataNode container metadata scanner](container_metadata.md) - related group
* [DataNode volume scanner iterations](background_volume.md) - related group
* [Container Merkle tree reconciliation](container_merkle.md) - related group
* [DataNode disk read and write IO](volume_io.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [AbstractBackgroundContainerScanner.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractBackgroundContainerScanner.java)
* [AbstractContainerScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java)
* [ContainerScanHelper.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java)
* [BackgroundContainerDataScanner.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/BackgroundContainerDataScanner.java)
* [ContainerDataScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerDataScannerMetrics.java)
