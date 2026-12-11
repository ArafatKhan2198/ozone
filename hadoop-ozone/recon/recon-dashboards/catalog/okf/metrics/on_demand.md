---
type: Ozone Metric Group
title: On-demand container scanner
description: DataNode on-demand container scanner totals, containers scanned and containers newly marked unhealthy, reported by each DataNode.
tags:
- datanode
- scanner
- container
- unhealthy
x-ozone-group: on_demand
x-ozone-services:
- datanode
x-ozone-prefixes:
- on_demand_scanner_
x-ozone-aliases:
- on-demand scanner
- container scanner
- scan container
- unhealthy container
- corrupt container
- bit rot
- container integrity
- container scan on read error
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 1
x-ozone-not:
- term: num_scan_iterations as scan activity
  why: only the background scanner increments it, so it stays 0 here
  instead: num_containers_scanned
x-ozone-prefer:
- For container health counts seen by SCM (missing, under-replicated, unhealthy) use replication_manager; for the background data scanner use container_data; this group is only the on-demand scanner.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: AbstractContainerScannerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java
  title: AbstractContainerScannerMetrics.java
- id: ContainerScanHelper
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java
  title: ContainerScanHelper.java
---

# Overview

AbstractContainerScannerMetrics, instantiated as the OnDemandContainerScanner metrics on each DataNode and updated through ContainerScanHelper. num_containers_scanned counts containers whose on-demand scan completed. num_un_healthy_containers counts containers newly marked unhealthy, so containers already unhealthy are not counted again. Both are declared as gauges but only grow until the DataNode restarts, nothing resets them for on-demand scans.

# Use for
* Containers marked unhealthy by on-demand scans
* How many containers the on-demand scanner has scanned

# Watch out
* Not: num_scan_iterations as scan activity. Why: only the background scanner increments it, so it stays 0 here. Instead: num_containers_scanned.
* Prefer: For container health counts seen by SCM (missing, under-replicated, unhealthy) use replication_manager; for the background data scanner use container_data; this group is only the on-demand scanner.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `on_demand_scanner_metrics_num_containers_scanned` | gauge | count | - | Containers the on-demand scanner has completed scanning (data or metadata), incremented in ContainerScanHelper:92,125 except transient failures. Unlike the background scanner, nothing resets it for on-demand, so it keeps growing until restart. | Treat as cumulative: increase()/rate(); sum across datanodes. Declared gauge. | reviewed | AbstractContainerScannerMetrics.java:37 |
| `on_demand_scanner_metrics_num_scan_iterations` | counter | count | - | Declared as iterations of the scanner since restart. incNumScanIterations is called only by the background scanner (AbstractBackgroundContainerScanner:88), not by OnDemandContainerScanner, so this likely stays 0. | Expect 0; do not chart as scan activity. Use num_containers_scanned instead. | reviewed | AbstractContainerScannerMetrics.java:42 |
| `on_demand_scanner_metrics_num_un_healthy_containers` | gauge | count | - | Containers newly marked unhealthy by the on-demand scanner (incremented in ContainerScanHelper:158 only when markContainerUnhealthy returns true, so already-unhealthy containers are not recounted). Not reset for on-demand, so cumulative until restart. | Treat as cumulative: increase(); sum across datanodes. Alert on increase > 0. | reviewed | AbstractContainerScannerMetrics.java:40 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `on_demand_scanner_metrics_num_scan_iterations` | Declared as iterations of the scanner since restart. incNumScanIterations is called only by the background scanner (AbstractBackgroundContainerScanner:88), not by OnDemandContainerScanner, so this likely stays 0. |

# Examples

* Containers newly marked unhealthy per DataNode (unit `short`)

```promql
sum by (instance) (increase(on_demand_scanner_metrics_num_un_healthy_containers[1h]))
```

* On-demand scans completed per window (unit `short`)

```promql
sum(increase(on_demand_scanner_metrics_num_containers_scanned[10m]))
```

# See also
* [Container Merkle tree reconciliation](container_merkle.md) - related group
* [DataNode container data scanner](container_data.md) - related group
* [Replication Manager health](replication_manager.md) - related group
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [AbstractContainerScannerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/AbstractContainerScannerMetrics.java)
* [ContainerScanHelper.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/ozoneimpl/ContainerScanHelper.java)
