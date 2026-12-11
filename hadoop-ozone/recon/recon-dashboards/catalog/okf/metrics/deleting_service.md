---
type: Ozone Metric Group
title: OM key and directory deletion
description: Progress of the OM background services that purge deleted keys and directories and reclaim space (active object store and snapshots). Reported by the OM; only the leader OM does the work.
tags:
- om
- deletion
- space
- reclaim
- snapshot
x-ozone-group: deleting_service
x-ozone-services:
- om
x-ozone-prefixes:
- deleting_service_metrics_
x-ozone-aliases:
- key deleting service
- directory deleting service
- KeyDeletingService
- DirectoryDeletingService
- purge
- space reclaim
- deleted keys
- deleted table
- snapshot reclaim
- stalled deletion
- reclaimed bytes
x-ozone-metrics: 33
x-ozone-review:
  reviewed: 33
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum across OMs of num_keys_purged, num_dirs_purged, num_sub_dirs_moved_to_deleted_dir_table, num_sub_files_moved_to_deleted_table, num_rename_entries_purged
  why: purge requests are applied on every OM, so a sum multiplies the value
  instead: max across OMs, or one OM
- term: rate() of the *_last gauges
  why: they hold the result of one run, not a cumulative total
  instead: chart as is, max across OMs
- term: metrics_reset_time_stamp in milliseconds
  why: it is epoch seconds, the other timestamps are ms
  instead: time() - value
- term: rate() of keys_reclaimed_in_interval or reclaimed_size_in_interval
  why: they drop to 0 at the daily reset
  instead: chart as is, max across OMs
x-ozone-prefer:
- For the datanode-side block deletion that follows, use block_deleting; for SCM delete transactions and commands to DataNodes use scm_block; this group is the OM metadata side.
- For snapshot create, diff and purge operation counts use om_snapshot.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: DeletingServiceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/DeletingServiceMetrics.java
  title: DeletingServiceMetrics.java
- id: KeyDeletingService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/KeyDeletingService.java
  title: KeyDeletingService.java
- id: DirectoryDeletingService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/DirectoryDeletingService.java
  title: DirectoryDeletingService.java
- id: OMDirectoriesPurgeRequestWithFSO
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/key/OMDirectoriesPurgeRequestWithFSO.java
  title: OMDirectoriesPurgeRequestWithFSO.java
- id: OMKeyPurgeRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/key/OMKeyPurgeRequest.java
  title: OMKeyPurgeRequest.java
---

# Overview

DeletingServiceMetrics is updated by KeyDeletingService and DirectoryDeletingService, which run only on the leader OM, and by the Ratis purge handlers OMKeyPurgeRequest and OMDirectoriesPurgeRequestWithFSO, which run on every OM. The *_last gauges describe one run and are overwritten at the end of each run, with separate sets for the active object store (aos) and for snapshots (snap). The num_* counters are cumulative since OM start. The *_in_interval gauges accumulate since a daily reset.

# Use for
* Is the key or directory deletion service running or stalled (age of the last run timestamp)
* Keys and bytes reclaimed per run, and keys that could not be reclaimed yet (snapshot references)
* Rate of keys and directories sent for purge versus actually purged
* Space reclaimed in the last 24 hours

# Watch out
* Not: sum across OMs of num_keys_purged, num_dirs_purged, num_sub_dirs_moved_to_deleted_dir_table, num_sub_files_moved_to_deleted_table, num_rename_entries_purged. Why: purge requests are applied on every OM, so a sum multiplies the value. Instead: max across OMs, or one OM.
* Not: rate() of the *_last gauges. Why: they hold the result of one run, not a cumulative total. Instead: chart as is, max across OMs.
* Not: metrics_reset_time_stamp in milliseconds. Why: it is epoch seconds, the other timestamps are ms. Instead: time() - value.
* Not: rate() of keys_reclaimed_in_interval or reclaimed_size_in_interval. Why: they drop to 0 at the daily reset. Instead: chart as is, max across OMs.
* Prefer: For the datanode-side block deletion that follows, use block_deleting; for SCM delete transactions and commands to DataNodes use scm_block; this group is the OM metadata side.
* Prefer: For snapshot create, diff and purge operation counts use om_snapshot.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `deleting_service_metrics_aos_keys_iterated_last` | gauge | count | - | Number of keys the KeyDeletingService iterated over in its last run on the active object store. Overwritten at the end of each run. | Plot as is per OM. Not cumulative, so do not rate(). Only the leader OM runs deletion, so use max across OMs. | reviewed | DeletingServiceMetrics.java:104 |
| `deleting_service_metrics_aos_keys_not_reclaimable_last` | gauge | count | - | Number of iterated keys in the last KeyDeletingService run on the active object store that could not be reclaimed yet (for example still referenced by a snapshot). Part of `deleting_service_metrics_aos_keys_iterated_last`. | Plot as is per OM; max across OMs. Do not rate(). | reviewed | DeletingServiceMetrics.java:106 |
| `deleting_service_metrics_aos_keys_reclaimed_last` | gauge | count | - | Number of keys reclaimed (purged) by the last KeyDeletingService run on the active object store. Part of `deleting_service_metrics_aos_keys_iterated_last`. | Plot as is per OM; max across OMs. It is a per-run value, not cumulative; do not rate(). | reviewed | DeletingServiceMetrics.java:100 |
| `deleting_service_metrics_aos_reclaimed_size_last` | gauge | bytes | - | Replicated size in bytes of the keys reclaimed by the last KeyDeletingService run on the active object store. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:102 |
| `deleting_service_metrics_dds_aos_dirs_sent_for_purge_last` | gauge | count | - | Number of deleted directories on the active object store sent for purge in the last DirectoryDeletingService run. Counts initial deleted directories plus sub-directories that were themselves deleted in the run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:117 |
| `deleting_service_metrics_dds_aos_sub_dirs_last` | gauge | count | - | Number of sub-directories handled (marked or purged, as the run applies) on the active object store in the last DirectoryDeletingService run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:119 |
| `deleting_service_metrics_dds_aos_sub_files_last` | gauge | count | - | Number of sub-files handled on the active object store in the last DirectoryDeletingService run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:121 |
| `deleting_service_metrics_dds_cur_run_timestamp` | gauge | ms | - | Start time of the current DirectoryDeletingService run, in epoch milliseconds. Set when a run starts. | Plot as is or compute time() * 1000 - value for age. Per OM; use max across OMs. Do not rate(). | reviewed | DeletingServiceMetrics.java:94 |
| `deleting_service_metrics_dds_last_run_timestamp` | gauge | ms | - | Start time of the last completed DirectoryDeletingService run, in epoch milliseconds. Set at the end of a run. | Use time() * 1000 - value to alert on a stalled service. Per OM; max across OMs. Do not rate(). | reviewed | DeletingServiceMetrics.java:92 |
| `deleting_service_metrics_dds_snap_dirs_sent_for_purge_last` | gauge | count | - | Number of deleted directories in snapshots sent for purge in the last DirectoryDeletingService run. Counts initial deleted directories plus sub-directories that were themselves deleted in the run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:123 |
| `deleting_service_metrics_dds_snap_sub_dirs_last` | gauge | count | - | Number of sub-directories handled in snapshots in the last DirectoryDeletingService run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:125 |
| `deleting_service_metrics_dds_snap_sub_files_last` | gauge | count | - | Number of sub-files handled in snapshots in the last DirectoryDeletingService run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:127 |
| `deleting_service_metrics_kds_cur_run_timestamp` | gauge | ms | - | Start time of the current KeyDeletingService run, in epoch milliseconds. | Plot as is or time() * 1000 - value. Per OM; max across OMs. Do not rate(). | reviewed | DeletingServiceMetrics.java:90 |
| `deleting_service_metrics_kds_last_run_timestamp` | gauge | ms | - | Start time of the last completed KeyDeletingService run, in epoch milliseconds. | Use time() * 1000 - value to alert on a stalled service. Per OM; max across OMs. Do not rate(). | reviewed | DeletingServiceMetrics.java:88 |
| `deleting_service_metrics_keys_reclaimed_in_interval` | gauge | count | - | Keys reclaimed since the last 24 hour reset. Added to after each KeyDeletingService run; reset to 0 on the first update after more than 24 hours have passed since metrics_reset_time_stamp. | Plot as is per OM; it is a sawtooth that drops at the daily reset, so do not rate() across a reset. Use max across OMs. | reviewed | DeletingServiceMetrics.java:80 |
| `deleting_service_metrics_last_aos_purge_term_id` | gauge | other | - | Raft term of the last key or directory purge transaction applied on the active object store. Only moves forward. | Plot as is, or compare with the transaction id. Not a rate. Use max across OMs. | reviewed | DeletingServiceMetrics.java:136 |
| `deleting_service_metrics_last_aos_purge_transaction_id` | gauge | other | - | Raft transaction index of the last key or directory purge applied on the active object store. Used so a deletion service run does not start before the previous purge is flushed. | Plot as is; rate() of it only shows the purge transaction advance speed, not data volume. Use max across OMs. | reviewed | DeletingServiceMetrics.java:138 |
| `deleting_service_metrics_metrics_reset_time_stamp` | gauge | s | - | Time the 24 hour interval metrics (keys_reclaimed_in_interval, reclaimed_size_in_interval) were last reset. Stored as epoch SECONDS (Instant.getEpochSecond), unlike the other timestamps, which are ms. The description string does not say the unit. | Plot as is or time() - value for age. Do not rate(). | reviewed | DeletingServiceMetrics.java:78 |
| `deleting_service_metrics_num_dirs_purged` | counter | count | - | Total directories purged by directory purge requests (OMDirectoriesPurgeRequestWithFSO) since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Updated on every OM when the purge transaction is applied (not only the leader), so do not sum across OMs; use max or one OM. | reviewed | DeletingServiceMetrics.java:60 |
| `deleting_service_metrics_num_dirs_sent_for_purge` | counter | count | - | Total deleted directories the DirectoryDeletingService sent for purge since OM start. Cumulative (monotonic; resets only on OM restart). Counts initial deleted directories plus sub-directories that were themselves deleted in the run. | Use rate() or increase(); resets on OM restart. Use sum across OMs. | reviewed | DeletingServiceMetrics.java:44 |
| `deleting_service_metrics_num_keys_processed` | counter | count | - | Total keys the KeyDeletingService processed (purged keys batch size) since OM start. Cumulative (monotonic; resets only on OM restart). | Use rate() or increase(); resets on OM restart. Use sum across OMs. | reviewed | DeletingServiceMetrics.java:53 |
| `deleting_service_metrics_num_keys_purged` | counter | count | - | Total keys purged by key purge requests (OMKeyPurgeRequest) since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Updated on every OM when the purge transaction is applied (not only the leader), so do not sum across OMs; use max or one OM. | reviewed | DeletingServiceMetrics.java:69 |
| `deleting_service_metrics_num_keys_sent_for_purge` | counter | count | - | Total deleted keys the KeyDeletingService sent for purge since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Use sum across OMs. | reviewed | DeletingServiceMetrics.java:55 |
| `deleting_service_metrics_num_rename_entries_purged` | counter | count | - | Total renamed-key table entries purged by key purge requests since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Updated on every OM when the purge transaction is applied (not only the leader), so do not sum across OMs; use max or one OM. | reviewed | DeletingServiceMetrics.java:71 |
| `deleting_service_metrics_num_sub_dirs_moved_to_deleted_dir_table` | counter | count | - | Total sub-directories moved to the deleted directory table by directory purge requests since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Updated on every OM when the purge transaction is applied (not only the leader), so do not sum across OMs; use max or one OM. | reviewed | DeletingServiceMetrics.java:64 |
| `deleting_service_metrics_num_sub_dirs_sent_for_purge` | counter | count | - | Total sub-directories the DirectoryDeletingService sent for purge (to be moved) since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Use sum across OMs. | reviewed | DeletingServiceMetrics.java:46 |
| `deleting_service_metrics_num_sub_files_moved_to_deleted_table` | counter | count | - | Total sub-files moved to the deleted table by directory purge requests since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Updated on every OM when the purge transaction is applied (not only the leader), so do not sum across OMs; use max or one OM. | reviewed | DeletingServiceMetrics.java:62 |
| `deleting_service_metrics_num_sub_files_sent_for_purge` | counter | count | - | Total sub-files the DirectoryDeletingService sent for purge (to be moved) since OM start. Cumulative (monotonic; only a test-only method resets it). | Use rate() or increase(); resets on OM restart. Use sum across OMs. | reviewed | DeletingServiceMetrics.java:48 |
| `deleting_service_metrics_reclaimed_size_in_interval` | gauge | bytes | - | Replicated size in bytes of keys reclaimed since the last 24 hour reset. Same reset logic as keys_reclaimed_in_interval. | Plot as is per OM; sawtooth that drops at the daily reset, so do not rate() across a reset. Use max across OMs. | reviewed | DeletingServiceMetrics.java:82 |
| `deleting_service_metrics_snap_keys_iterated_last` | gauge | count | - | Number of keys the KeyDeletingService iterated over in its last run on snapshots. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:112 |
| `deleting_service_metrics_snap_keys_not_reclaimable_last` | gauge | count | - | Number of iterated snapshot keys in the last KeyDeletingService run that could not be reclaimed yet. Part of `deleting_service_metrics_snap_keys_iterated_last`. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:114 |
| `deleting_service_metrics_snap_keys_reclaimed_last` | gauge | count | - | Number of snapshot keys reclaimed by the last KeyDeletingService run. Part of `deleting_service_metrics_snap_keys_iterated_last`. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:108 |
| `deleting_service_metrics_snap_reclaimed_size_last` | gauge | bytes | - | Replicated size in bytes of snapshot keys reclaimed by the last KeyDeletingService run. | Plot as is per OM; max across OMs. Per-run value, do not rate(). | reviewed | DeletingServiceMetrics.java:110 |

# Examples

* Keys sent for purge per second (unit `ops`)

```promql
sum(rate(deleting_service_metrics_num_keys_sent_for_purge[5m]))
```

* Keys actually purged per second (applied on every OM) (unit `ops`)

```promql
max(rate(deleting_service_metrics_num_keys_purged[5m]))
```

* Age of the last KeyDeletingService run (unit `s`)

```promql
time() - max(deleting_service_metrics_kds_last_run_timestamp) / 1000
```

* Bytes reclaimed in the last 24 hour interval (unit `bytes`)

```promql
max(deleting_service_metrics_reclaimed_size_in_interval)
```

# See also
* [DataNode block deletion](block_deleting.md) - related group
* [SCM block deletion and block RPC](scm_block.md) - related group
* [OM snapshot disk and defrag](om_snapshot.md) - related group
* [OM request counters](om_metrics.md) - related group
* [OM key lifecycle expiration](key_lifecycle.md) - related group
* [DataNode block deletion](../topics/datanode-block-deletion.md) - topic
* [OM key deletion and lifecycle](../topics/om-key-deletion-lifecycle.md) - topic

# Sources

* [DeletingServiceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/DeletingServiceMetrics.java)
* [KeyDeletingService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/KeyDeletingService.java)
* [DirectoryDeletingService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/DirectoryDeletingService.java)
* [OMDirectoriesPurgeRequestWithFSO.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/key/OMDirectoriesPurgeRequestWithFSO.java)
* [OMKeyPurgeRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/key/OMKeyPurgeRequest.java)
