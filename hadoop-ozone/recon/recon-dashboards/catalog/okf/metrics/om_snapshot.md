---
type: Ozone Metric Group
title: OM snapshot disk and defrag
description: On-disk size and file counts of OM snapshot directories, plus snapshot defragmentation, purge and move-table-keys counters, reported by each OM.
tags:
- om
- snapshot
- defrag
- disk
- sst
x-ozone-group: om_snapshot
x-ozone-services:
- om
x-ozone-prefixes:
- om_snapshot_directory_
- om_snapshot_internal_
x-ozone-aliases:
- snapshot disk usage
- db.snapshots size
- snapshot defragmentation
- defrag failures
- snapshot purge
- SST file count
- snapshot backup dir
- snapshot diff SST
- snapshot count on disk
- SnapshotMoveTableKeys
- snapshot set property
x-ozone-metrics: 21
x-ozone-review:
  reviewed: 21
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum() of purge, set-property and move-table-keys counters across OMs
  why: they are applied through Ratis and counted on every OM
  instead: max across OMs, or one OM
- term: snapshot directory gauges equal to 0 as no snapshots
  why: a failed refresh or missing directory also resets them to 0
  instead: check om_snapshot_directory_metrics_last_update_time
- term: num_snapshot_purges as number of purged snapshots
  why: one request can purge several snapshots
  instead: read it as a request count
- term: num_snapshot_defrag_fails as full plus inc failures
  why: it also counts other IOExceptions in the same defrag
  instead: compare with num_snapshot_defrag only for a failure ratio
x-ozone-prefer:
- For snapshot create, delete and diff operation counters use om_metrics; this group covers disk usage and background defrag.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SnapshotDefragService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/defrag/SnapshotDefragService.java
  title: SnapshotDefragService.java
- id: OMSnapshotDirectoryMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/OMSnapshotDirectoryMetrics.java
  title: OMSnapshotDirectoryMetrics.java
- id: OMSnapshotMoveTableKeysRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotMoveTableKeysRequest.java
  title: OMSnapshotMoveTableKeysRequest.java
- id: OMSnapshotPurgeRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotPurgeRequest.java
  title: OMSnapshotPurgeRequest.java
- id: OMSnapshotSetPropertyRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotSetPropertyRequest.java
  title: OMSnapshotSetPropertyRequest.java
- id: OMPeriodicMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ha/OMPeriodicMetrics.java
  title: OMPeriodicMetrics.java
---

# Overview

om_snapshot_directory_metrics_* come from OMSnapshotDirectoryMetrics, refreshed periodically by OMPeriodicMetrics on each OM: size and file counts of the db.snapshots directory and of the SST backup directory used by snapshot diff. If an update fails the gauges are reset to 0 and last_update_time keeps its old value. om_snapshot_internal_metrics_* come from OMSnapshotInternalMetrics: counters of SnapshotDefragService runs (full for the first snapshot in a chain, incremental otherwise), snapshot purge, set-property and move-table-keys requests. Purge, set-property and move-table-keys are replicated through Ratis, so every OM counts them; defrag counters are per OM.

# Use for
* Disk space used by snapshots per OM
* Snapshot defragmentation progress, skips and failures
* Snapshot purge and move-table-keys activity and failures
* Freshness of the snapshot directory gauges

# Watch out
* Not: sum() of purge, set-property and move-table-keys counters across OMs. Why: they are applied through Ratis and counted on every OM. Instead: max across OMs, or one OM.
* Not: snapshot directory gauges equal to 0 as no snapshots. Why: a failed refresh or missing directory also resets them to 0. Instead: check om_snapshot_directory_metrics_last_update_time.
* Not: num_snapshot_purges as number of purged snapshots. Why: one request can purge several snapshots. Instead: read it as a request count.
* Not: num_snapshot_defrag_fails as full plus inc failures. Why: it also counts other IOExceptions in the same defrag. Instead: compare with num_snapshot_defrag only for a failure ratio.
* Prefer: For snapshot create, delete and diff operation counters use om_metrics; this group covers disk usage and background defrag.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `om_snapshot_directory_metrics_db_snapshots_dir_size` | gauge | bytes | - | Total size in bytes of the regular files under the db.snapshots directory (all snapshot checkpoint dirs). Files hard-linked into several checkpoints are counted once by inode. Refreshed periodically by a background task, and reset to 0 if the store is not RocksDB or the directory is missing. | Plot as is per OM node, or max across OMs. Not a counter, do not rate(). It is stale by up to the update interval; check last_update_time. | reviewed | OMSnapshotDirectoryMetrics.java:174 |
| `om_snapshot_directory_metrics_last_update_time` | gauge | ms | - | Wall-clock time in epoch milliseconds when the snapshot directory metrics were last successfully recomputed. 0 until the first successful update. A failed update does not change it, but resets the other directory gauges to 0. | Use time() - metric/1000 to get the age of the other snapshot directory gauges and alert if it grows far beyond the update interval. Per node. | reviewed | OMPeriodicMetrics.java:70 |
| `om_snapshot_directory_metrics_num_snapshots` | gauge | count | - | Number of snapshot checkpoint directories found directly under the db.snapshots directory. This counts directories on disk, including more than one version of a snapshot checkpoint if defragmentation left old ones. | Plot as is per OM node. Do not rate(). Reset to 0 when the directory cannot be read. | reviewed | OMSnapshotDirectoryMetrics.java:155 |
| `om_snapshot_directory_metrics_sst_backup_dir_size` | gauge | bytes | - | Total size in bytes of files in the RocksDB checkpoint differ SST backup directory (used for snapshot diff). Counted by inode once. | Plot as is per OM node. Do not rate(). 0 when the backup dir does not exist. | reviewed | OMSnapshotDirectoryMetrics.java:168 |
| `om_snapshot_directory_metrics_sst_backup_sst_files_count` | gauge | count | - | Number of .sst files in the RocksDB checkpoint differ SST backup directory. | Plot as is per OM node. Do not rate(). | reviewed | OMSnapshotDirectoryMetrics.java:168 |
| `om_snapshot_directory_metrics_total_sst_files_count` | gauge | count | - | Number of .sst files across all snapshot checkpoint directories, with hard-linked files counted once by inode. | Plot as is per OM node. Do not rate(). | reviewed | OMSnapshotDirectoryMetrics.java:155 |
| `om_snapshot_internal_metrics_num_snapshot_defrag` | counter | count | - | Number of snapshots successfully defragmented (full or incremental) since the OM started. Incremented after the new checkpoint is switched in. | rate() or increase() per OM node. Equals full_defrag plus inc_defrag. Defrag runs on a timer, so expect bursts. | reviewed | SnapshotDefragService.java:782 |
| `om_snapshot_internal_metrics_num_snapshot_defrag_fails` | counter | count | - | Number of times the defrag service caught an IOException while defragmenting one snapshot. This includes full and incremental defrag step failures (rethrown to this handler) and any other IOException in the same snapshot defrag (for example ingesting the remaining tables or checking whether defrag is needed), so it can exceed full_fails plus inc_fails. | increase() per OM node for alerting on failures. Compare with num_snapshot_defrag for a failure ratio. | reviewed | SnapshotDefragService.java:850 |
| `om_snapshot_internal_metrics_num_snapshot_defrag_snapshot_skipped` | counter | count | - | Number of snapshots the defrag service looked at and skipped, because the snapshot is not active or does not need defragmentation. | rate() or increase() per OM node. A high steady rate is normal when everything is already defragmented, since each run re-checks every snapshot. | reviewed | SnapshotDefragService.java:695 |
| `om_snapshot_internal_metrics_num_snapshot_full_defrag` | counter | count | - | Number of successful full defragmentations, done for the first snapshot in a chain (no previous snapshot). Part of `om_snapshot_internal_metrics_num_snapshot_defrag`. | rate() or increase() per OM node. | reviewed | SnapshotDefragService.java:784 |
| `om_snapshot_internal_metrics_num_snapshot_full_defrag_fails` | counter | count | - | Number of full defragmentations that threw an IOException in the full defrag step. Part of `om_snapshot_internal_metrics_num_snapshot_defrag_fails`. | increase() per OM node for alerting. | reviewed | SnapshotDefragService.java:741 |
| `om_snapshot_internal_metrics_num_snapshot_full_defrag_tables_compacted` | counter | count | - | Total number of tables compacted during full defragmentation. Incremented by the count of tables compacted in each full defrag. | rate() or increase() per OM node. Divide by increase of num_snapshot_full_defrag for tables per defrag. | reviewed | SnapshotDefragService.java:308 |
| `om_snapshot_internal_metrics_num_snapshot_inc_defrag` | counter | count | - | Number of successful incremental defragmentations, done for snapshots that have a previous snapshot in the chain. Part of `om_snapshot_internal_metrics_num_snapshot_defrag`. | rate() or increase() per OM node. | reviewed | SnapshotDefragService.java:786 |
| `om_snapshot_internal_metrics_num_snapshot_inc_defrag_delta_files_processed` | counter | count | - | Total number of delta SST files found for incremental defragmentation. Incremented by the number of delta files as soon as they are computed, before they are processed, so a defrag that fails later is still counted. | rate() or increase() per OM node. Divide by increase of num_snapshot_inc_defrag for delta files per defrag. | reviewed | SnapshotDefragService.java:394 |
| `om_snapshot_internal_metrics_num_snapshot_inc_defrag_fails` | counter | count | - | Number of incremental defragmentations that threw an IOException in the incremental defrag step. Part of `om_snapshot_internal_metrics_num_snapshot_defrag_fails`. | increase() per OM node for alerting. | reviewed | SnapshotDefragService.java:752 |
| `om_snapshot_internal_metrics_num_snapshot_move_table_keys` | counter | count | - | Number of successfully applied SnapshotMoveTableKeys requests (moving deleted keys or dirs between snapshots) since the OM started. | rate() or increase() per OM node. Requests are replicated through Ratis, so all OMs in the quorum count them. | reviewed | OMSnapshotMoveTableKeysRequest.java:229 |
| `om_snapshot_internal_metrics_num_snapshot_move_table_keys_fails` | counter | count | - | Number of SnapshotMoveTableKeys requests that failed with an IOException, including the benign case where the next snapshot in the chain is not active and the move is ignored. | increase() per OM node for alerting. | reviewed | OMSnapshotMoveTableKeysRequest.java:260 |
| `om_snapshot_internal_metrics_num_snapshot_purge_fails` | counter | count | - | Number of snapshot purge requests that failed with an IOException. | increase() per OM node for alerting. A purge failure after a partial update terminates the OM. | reviewed | OMSnapshotPurgeRequest.java:165 |
| `om_snapshot_internal_metrics_num_snapshot_purges` | counter | count | - | Number of snapshot purge requests (internal cleanup of deleted snapshots) that succeeded. One request can purge several snapshots, so this is a request count, not a snapshot count. | rate() or increase() per OM node. | reviewed | OMSnapshotPurgeRequest.java:147 |
| `om_snapshot_internal_metrics_num_snapshot_set_properties` | counter | count | - | Number of snapshots whose properties were successfully updated by SnapshotSetProperty requests since the OM started. One request can carry several snapshots and each one is counted, so this is not a request count. | rate() or increase() per OM node. | reviewed | OMSnapshotSetPropertyRequest.java:175 |
| `om_snapshot_internal_metrics_num_snapshot_set_property_fails` | counter | count | - | Number of SnapshotSetProperty requests that failed. | increase() per OM node for alerting. | reviewed | OMSnapshotSetPropertyRequest.java:187 |

# Examples

* Snapshot directory size per OM (unit `bytes`)

```promql
max by (instance) (om_snapshot_directory_metrics_db_snapshots_dir_size)
```

* Snapshots on disk per OM (unit `short`)

```promql
max by (instance) (om_snapshot_directory_metrics_num_snapshots)
```

* Snapshots defragmented per hour per OM (unit `short`)

```promql
sum by (instance) (increase(om_snapshot_internal_metrics_num_snapshot_defrag[1h]))
```

* Age of snapshot directory metrics (unit `s`)

```promql
time() - max by (instance) (om_snapshot_directory_metrics_last_update_time) / 1000
```

# See also
* [OM request counters](om_metrics.md) - related group
* [OM request latency breakdown](om_performance.md) - related group
* [DB checkpoint servlet](db_checkpoint.md) - related group
* [OM key and directory deletion](deleting_service.md) - related group
* [OM snapshots](../topics/om-snapshots.md) - topic

# Sources

* [SnapshotDefragService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/defrag/SnapshotDefragService.java)
* [OMSnapshotDirectoryMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/OMSnapshotDirectoryMetrics.java)
* [OMSnapshotMoveTableKeysRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotMoveTableKeysRequest.java)
* [OMSnapshotPurgeRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotPurgeRequest.java)
* [OMSnapshotSetPropertyRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/snapshot/OMSnapshotSetPropertyRequest.java)
* [OMPeriodicMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ha/OMPeriodicMetrics.java)
