---
type: Ozone Metric Group
title: DataNode container metadata scanner
description: Progress and findings of the background container metadata scanner on each DataNode, reported by the DataNode.
tags:
- datanode
- scanner
- container
- metadata
x-ozone-group: container_metadata
x-ozone-services:
- datanode
x-ozone-prefixes:
- container_metadata_scanner_
x-ozone-aliases:
- metadata scanner
- container metadata scan
- scan iteration
- corrupt container metadata
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: plot num_un_healthy_containers or num_containers_scanned raw
  why: both reset to 0 at the end of each iteration
  instead: max_over_time over the dashboard range
x-ozone-prefer:
- For the data (checksum) scanner use container_data, which has one series per volume.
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
- id: ContainerMetadataScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerMetadataScannerMetrics.java
  title: ContainerMetadataScannerMetrics.java
- id: ContainerScanHelper
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java
  title: ContainerScanHelper.java
- id: AbstractContainerScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java
  title: AbstractContainerScannerMetrics.java
---

# Overview

ContainerMetadataScannerMetrics is updated by the single background metadata scanner of a DataNode (AbstractBackgroundContainerScanner). num_containers_scanned and num_un_healthy_containers are gauges for the current iteration and are reset to 0 when it ends. num_scan_iterations counts completed passes since DataNode restart. The metadata scanner checks container metadata files and DB, not block data.

# Use for
* Whether the metadata scanner completes passes
* Containers newly marked unhealthy by the metadata scan

# Watch out
* Not: plot num_un_healthy_containers or num_containers_scanned raw. Why: both reset to 0 at the end of each iteration. Instead: max_over_time over the dashboard range.
* Prefer: For the data (checksum) scanner use container_data, which has one series per volume.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_metadata_scanner_metrics_num_containers_scanned` | gauge | count | - | Gauge: containers whose metadata was scanned (not transient failures) in the current metadata scanner iteration. Reset to 0 when the iteration ends. One scanner per datanode. | Plot as is per node; it resets each iteration so use max_over_time to catch values. Do not rate(). | reviewed | AbstractContainerScannerMetrics.java |
| `container_metadata_scanner_metrics_num_scan_iterations` | counter | count | - | Counter: completed passes of the metadata scanner over all containers since datanode restart. | increase() over the window. | reviewed | AbstractContainerScannerMetrics.java |
| `container_metadata_scanner_metrics_num_un_healthy_containers` | gauge | count | - | Gauge: containers newly marked unhealthy by the metadata scanner in the current iteration. Reset to 0 at iteration end. | Plot as is per node; it resets each iteration so use max_over_time to catch values. Do not rate(). | reviewed | AbstractContainerScannerMetrics.java |

# Examples

* Completed metadata scan passes per hour (unit `short`)

```promql
increase(container_metadata_scanner_metrics_num_scan_iterations[1h])
```

* Newly unhealthy containers found (unit `short`)

```promql
max_over_time(container_metadata_scanner_metrics_num_un_healthy_containers[1h])
```

# See also
* [DataNode container data scanner](container_data.md) - related group
* [DataNode volume scanner iterations](background_volume.md) - related group
* [Container Merkle tree reconciliation](container_merkle.md) - related group

# Sources

* [AbstractBackgroundContainerScanner.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractBackgroundContainerScanner.java)
* [ContainerMetadataScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerMetadataScannerMetrics.java)
* [ContainerScanHelper.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java)
* [AbstractContainerScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java)
