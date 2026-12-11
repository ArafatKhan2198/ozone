---
type: Ozone Monitoring Topic
title: DataNode volumes and disks
description: DataNode disk capacity and usage, disk I/O throughput and latency, failed volumes, volume scanner and disk balancer; reported by each DataNode.
tags:
- datanode
- disk
- volume
- capacity
- io
x-ozone-aliases:
- disk
- disk full
- disk usage
- capacity
- free space
- bad volume
- failed disk
- volume scanner
- disk balancer
- disk IO
- out of space
x-ozone-groups:
  primary:
  - volume_info
  - volume_io
  - volume_health
  secondary:
  - volume_utilization
  - background_volume
  - datanode_storage
  - disk_balancer
  - container_health
  - container_data
x-ozone-not:
- term: volume_utilization for DataNode disks
  why: it is Ozone volume quota on the OM, not DataNode disks
  instead: volume_info_metrics_* per storagedirectory
- term: volume_info_metrics_data_hdds_filesystem_available as space Ozone can use
  why: it is raw OS free space, ignoring reserved space
  instead: volume_info_metrics_data_hdds_ozone_available
- term: volume_health to find which disk failed
  why: series are per DataNode volume set
  instead: volume_info per storagedirectory or the DataNode log
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How full is each DataNode disk, and how much can Ozone still write?
* Are there failed data or metadata volumes?
* Disk read and write throughput and latency per disk.
* Is the volume scanner or disk balancer running or failing?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Ozone used and capacity per disk | `volume_info_metrics_data_hdds_ozone_used`, `volume_info_metrics_data_hdds_ozone_capacity` | [DataNode volume space and limits](../metrics/volume_info.md) | ratio per `storagedirectory`, `percentunit` |
| Space left, no-more-writes flag | `volume_info_metrics_data_hdds_ozone_available`, `volume_info_metrics_data_hdds_available_space_insufficient` | [DataNode volume space and limits](../metrics/volume_info.md) | as is, `bytes`; flag 1 = no more writes |
| Failed volumes | `volume_health_metrics_data_volume_num_failed_volumes`, `volume_health_metrics_meta_volume_num_failed_volumes` | [DataNode volume health counts](../metrics/volume_health.md) | `max by (instance)`, alert > 0 |
| Disk read and write bytes | `volume_io_stats_read_bytes`, `volume_io_stats_write_bytes` | [DataNode disk read and write IO](../metrics/volume_io.md) | rate per `storagedirectory` |
| Disk I/O latency | `volume_io_stats_write_latency60s99th_percentile_latency`, `volume_io_stats_read_time_avg_time` | [DataNode disk read and write IO](../metrics/volume_io.md) | `ms`, as is, per disk |
| Node total Ozone usage | `datanode_storage_metrics_ozone_used`, `datanode_storage_metrics_ozone_capacity` | [DataNode total Ozone storage](../metrics/datanode_storage.md) | `sum(used) / sum(capacity)`, never avg of percent |
| Volume scanner activity | `background_volume_scanner_metrics_num_scan_iterations` | [DataNode volume scanner iterations](../metrics/background_volume.md) | `increase(...[1h])` |
| Container data scanner | `container_data_scanner_metrics_num_un_healthy_containers` | [DataNode container data scanner](../metrics/container_data.md) | `max_over_time(...[1h])`, it resets each pass |
| Disk balancer moves | `disk_balancer_service_metrics_success_count`, `disk_balancer_service_metrics_failure_count` | [DataNode disk balancer](../metrics/disk_balancer.md) | `increase(...[1h])` |
| Pointer: Recon container health | `container_health_task_metrics_run_failure_count` | [Recon container health task](../metrics/container_health.md) | not disk data |
| Pointer: Ozone volume quota (OM) | `volume_utilization_metrics_volume_used_namespace` | [Ozone volume quota and namespace](../metrics/volume_utilization.md) | not disks; `max by (volumename)` |

# Panels to build
* Used fraction and available bytes per disk; failed volumes per DataNode.
* Disk throughput and p99 latency per disk (`Bps`, `ms`); disk balancer moves per hour.

# Examples
* Ozone used fraction per disk
```promql
max by (instance, storagedirectory) (volume_info_metrics_data_hdds_ozone_used / volume_info_metrics_data_hdds_ozone_capacity)
```
* Failed data volumes per DataNode
```promql
max by (instance) (volume_health_metrics_data_volume_num_failed_volumes)
```
* Disk write bytes per second per disk
```promql
sum by (instance, storagedirectory) (rate(volume_io_stats_write_bytes[1m]))
```
* Disk write p99 latency, `ms`
```promql
max by (instance, storagedirectory) (volume_io_stats_write_latency60s99th_percentile_latency)
```

# Watch out
* The disk is the `storagedirectory` label. I/O latency percentiles are per disk: never average or sum them; `avg_time` keeps its last value on an idle disk.
* The disk balancer moves containers between disks of one DataNode only; for cluster balancing use the container balancer.

# See also
* [DataNode container replication](datanode-container-replication.md) - container scan and reconcile work
