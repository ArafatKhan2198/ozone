---
type: Ozone Metric Group
title: DataNode disk read and write IO
description: Bytes, operation counts and latency of reads and writes on each DataNode HDDS volume (disk throughput, IOPS, latency percentiles), reported by the DataNode.
tags:
- datanode
- volume
- disk
- io
- latency
x-ozone-group: volume_io
x-ozone-services:
- datanode
x-ozone-prefixes:
- volume_io_stats_
x-ozone-aliases:
- disk throughput
- disk IOPS
- disk latency
- read bytes
- write bytes
- slow disk
- volume IO
- disk read latency
- disk write latency
- p99 disk latency
x-ozone-metrics: 10
x-ozone-review:
  reviewed: 10
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: average or sum the percentile latency gauges across volumes or DataNodes
  why: percentiles cannot be averaged
  instead: chart per volume, or max by (instance, storagedirectory)
- term: rate() on latency60s_num_ops
  why: it is the sample count of the current 60 second window, a gauge
  instead: rate(volume_io_stats_read_op_count[1m]) for operation counts
- term: avg of read_time_avg_time across disks
  why: disks carry different load and avg_time keeps its last value while idle
  instead: weight by rate of read_time_num_ops
x-ozone-prefer:
- For per-command latency and counts (GetBlock, WriteChunk) use storage_container; this group is the disk view.
- For disk space and free-space limits use volume_info.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: VolumeIOStats
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeIOStats.java
  title: VolumeIOStats.java
- id: ChunkUtils
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/helpers/ChunkUtils.java
  title: ChunkUtils.java
- id: KeyValueHandler
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/KeyValueHandler.java
  title: KeyValueHandler.java
---

# Overview

VolumeIOStats keeps one set of series per DataNode HDDS volume (source VolumeIOStats-<volume root path>, split by the storagedirectory label). ChunkUtils updates the write and read byte, op-count and time metrics when chunk data is written or read, and KeyValueHandler adds the readBlock streaming path. Time is in milliseconds. read_latency and write_latency are 60 second quantile gauges (50/75/90/95/99th), and their latency60s_num_ops is a windowed gauge, not a counter. The timed read span of readBlock includes sending data to the client, so it is not pure disk latency.

# Use for
* Read and write throughput per DataNode and per disk
* Read and write IOPS per disk
* Slow disk detection with p99 latency per volume
* Average read or write time weighted by load

# Watch out
* Not: average or sum the percentile latency gauges across volumes or DataNodes. Why: percentiles cannot be averaged. Instead: chart per volume, or max by (instance, storagedirectory).
* Not: rate() on latency60s_num_ops. Why: it is the sample count of the current 60 second window, a gauge. Instead: rate(volume_io_stats_read_op_count[1m]) for operation counts.
* Not: avg of read_time_avg_time across disks. Why: disks carry different load and avg_time keeps its last value while idle. Instead: weight by rate of read_time_num_ops.
* Prefer: For per-command latency and counts (GetBlock, WriteChunk) use storage_container; this group is the disk view.
* Prefer: For disk space and free-space limits use volume_info.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `volume_io_stats_read_bytes` | counter | bytes | - | Bytes read from the volume since start. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | rate() for throughput per volume; sum across volumes or nodes. | reviewed | VolumeIOStats.java:36 |
| `volume_io_stats_read_latency` | quantiles | ms | percentiles 60s: 50,75,90,95,99 | Read I/O latency quantiles (50/75/90/95/99th) over a 60 second window, for the volume. Values are milliseconds (sampled from Time.monotonicNow difference), though the registered description says ms and unit label is 'latency'. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | Per volume/node only; never average or sum percentiles across nodes. Plot as is. | reviewed | VolumeIOStats.java:70 |
| `volume_io_stats_read_latency60s_num_ops` | gauge | ops | - | Number of read samples in the current 60 second quantile window, from MutableQuantiles. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | Plot as is; it is a windowed gauge, not a counter, so do not rate(). Use read_op_count for totals. | reviewed | VolumeIOStats.java:70 |
| `volume_io_stats_read_op_count` | counter | ops | - | Read operations done on the volume since start. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | rate() for read IOPS; sum across volumes or nodes. | reviewed | VolumeIOStats.java:38 |
| `volume_io_stats_read_time` | rate | ms | avg_time, num_ops | Duration of each read operation on the volume in milliseconds (MutableRate). num_ops is the number of reads timed. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across volumes. | reviewed | VolumeIOStats.java:43 |
| `volume_io_stats_write_bytes` | counter | bytes | - | Bytes written to the volume since start. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | rate() for write throughput; sum across volumes or nodes. | reviewed | VolumeIOStats.java:40 |
| `volume_io_stats_write_latency` | quantiles | ms | percentiles 60s: 50,75,90,95,99 | Write I/O latency quantiles (50/75/90/95/99th) over a 60 second window, in milliseconds. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | Per volume/node only; never average or sum percentiles across nodes. Plot as is. | reviewed | VolumeIOStats.java:73 |
| `volume_io_stats_write_latency60s_num_ops` | gauge | ops | - | Number of write samples in the current 60 second quantile window, from MutableQuantiles. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | Plot as is; windowed gauge, do not rate(). Use write_op_count for totals. | reviewed | VolumeIOStats.java:73 |
| `volume_io_stats_write_op_count` | counter | ops | - | Write operations done on the volume since start. Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | rate() for write IOPS; sum across volumes or nodes. | reviewed | VolumeIOStats.java:42 |
| `volume_io_stats_write_time` | rate | ms | avg_time, num_ops | Duration of each write operation on the volume in milliseconds (MutableRate; ChunkUtils.java:161-165). Instance is one datanode HDDS volume (source VolumeIOStats-<identifier>, identifier is the volume root path). | num_ops: rate(). avg_time: plot as is, never rate(); weight by num_ops rate across volumes. | reviewed | VolumeIOStats.java:47 |

# Examples

* Disk read throughput per DataNode (unit `Bps`)

```promql
sum by (instance) (rate(volume_io_stats_read_bytes[1m]))
```

* Disk write throughput per DataNode (unit `Bps`)

```promql
sum by (instance) (rate(volume_io_stats_write_bytes[1m]))
```

* Write p99 latency per volume (unit `ms`)

```promql
max by (instance, storagedirectory) (volume_io_stats_write_latency60s99th_percentile_latency)
```

* Read time average, weighted per DataNode (unit `ms`)

```promql
sum by (instance) (rate(volume_io_stats_read_time_num_ops[1m]) * volume_io_stats_read_time_avg_time) / sum by (instance) (rate(volume_io_stats_read_time_num_ops[1m]))
```

# See also
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode container operations](storage_container.md) - related group
* [DataNode request dispatcher](hdds_dispatcher.md) - related group
* [DataNode volume health counts](volume_health.md) - related group
* [DataNode read path](../topics/datanode-read-path.md) - topic
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic
* [DataNode write path](../topics/datanode-write-path.md) - topic

# Sources

* [VolumeIOStats.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/common/volume/VolumeIOStats.java)
* [ChunkUtils.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/helpers/ChunkUtils.java)
* [KeyValueHandler.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/keyvalue/KeyValueHandler.java)
