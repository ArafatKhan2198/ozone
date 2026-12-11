---
type: Ozone Metric Group
title: OM snapshot SST pruning
description: Progress of the OM background job that strips OMKeyInfo values from the backup SST files kept for snapshot diff (compaction DAG). Reported by the OM.
tags:
- om
- snapshot
- sst
- rocksdb
- pruning
x-ozone-group: sst_file
x-ozone-services:
- om
x-ozone-prefixes:
- sst_file_pruning_
x-ozone-aliases:
- SST pruning
- sst file pruning
- compaction DAG
- snapshot diff SST
- RocksDBCheckpointDiffer
- backup SST
- prune queue
- compaction log
- OMKeyInfo pruning
- snapdiff cleanup
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 6
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: files_pruned_last for totals
  why: it holds the count of the most recent batch only
  instead: increase() of files_pruned_total
- term: files_skipped_total as pruned files
  why: it counts files already missing from the backup directory
  instead: files_pruned_total
x-ozone-prefer:
- For snapshot create, diff and delete request counts use om_metrics; for snapshot directory size and SST file counts on disk use om_snapshot. This group is the background cleanup of backup SST files.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SSTFilePruningMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/rocksdb-checkpoint-differ/src/main/java/org/apache/ozone/rocksdiff/SSTFilePruningMetrics.java
  title: SSTFilePruningMetrics.java
- id: RocksDBCheckpointDiffer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/rocksdb-checkpoint-differ/src/main/java/org/apache/ozone/rocksdiff/RocksDBCheckpointDiffer.java
  title: RocksDBCheckpointDiffer.java
---

# Overview

The metrics are updated by RocksDBCheckpointDiffer on the OM, which removes the OMKeyInfo values from the backup SST files kept for snapshot diff to save disk space. The metric names contain the DB location of the OM DB (data_metadata_om_db), which is why every name starts with sst_file_pruning_metrics_data_metadata_om_db. It counts batches, pruned and skipped files, failures and the pending queue. compactions_processed is approximate and can be one too high per full batch.

# Use for
* Is snapshot diff SST pruning keeping up (prune queue size)
* Files pruned over a time range
* Pruning failures

# Watch out
* Not: files_pruned_last for totals. Why: it holds the count of the most recent batch only. Instead: increase() of files_pruned_total.
* Not: files_skipped_total as pruned files. Why: it counts files already missing from the backup directory. Instead: files_pruned_total.
* Prefer: For snapshot create, diff and delete request counts use om_metrics; for snapshot directory size and SST file counts on disk use om_snapshot. This group is the background cleanup of backup SST files.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `sst_file_pruning_metrics_data_metadata_om_db_compactions_processed` | counter | count | - | Total compactions processed by the OM snapshot-diff SST pruning job since start. Instance is the OM DB location (data/metadata/om.db). | Counter: use increase() or rate(); sum across nodes if needed. | reviewed | SSTFilePruningMetrics.java:50 |
| `sst_file_pruning_metrics_data_metadata_om_db_files_pruned_last` | gauge | count | - | SST files pruned in the most recent pruning batch. Overwritten each batch. | Plot as is per node. Not cumulative; use files_pruned_total with increase() for totals. | reviewed | SSTFilePruningMetrics.java:46 |
| `sst_file_pruning_metrics_data_metadata_om_db_files_pruned_total` | counter | count | - | Total backup SST files pruned of OMKeyInfo since start. | Counter: use increase() or rate(); sum across nodes if needed. | reviewed | SSTFilePruningMetrics.java:44 |
| `sst_file_pruning_metrics_data_metadata_om_db_files_skipped_total` | counter | count | - | Total SST files skipped because the file no longer exists in the backup directory (code: RocksDBCheckpointDiffer.java:1370-1373). The description says 'removed' but the update code counts missing files. | Counter: use increase() or rate(); sum across nodes if needed. | reviewed | SSTFilePruningMetrics.java:48 |
| `sst_file_pruning_metrics_data_metadata_om_db_prune_queue_size` | gauge | count | - | Pending pruning jobs in the queue, set after each batch. | Plot as is per node; a steadily rising value means pruning is falling behind. | reviewed | SSTFilePruningMetrics.java:52 |
| `sst_file_pruning_metrics_data_metadata_om_db_pruning_failures` | counter | count | - | Pruning batches that failed with IOException or InterruptedException. | Counter: use increase() or rate(); sum across nodes if needed. Alert on any increase. | reviewed | SSTFilePruningMetrics.java:58 |

# Examples

* SST files pruned per hour (unit `short`)

```promql
sum by (instance) (increase(sst_file_pruning_metrics_data_metadata_om_db_files_pruned_total[1h]))
```

* Pending prune queue (unit `short`)

```promql
max by (instance) (sst_file_pruning_metrics_data_metadata_om_db_prune_queue_size)
```

* Pruning failures in the last hour (unit `short`)

```promql
sum(increase(sst_file_pruning_metrics_data_metadata_om_db_pruning_failures[1h]))
```

# See also
* [OM snapshot disk and defrag](om_snapshot.md) - related group
* [OM request counters](om_metrics.md) - related group
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [OM snapshots](../topics/om-snapshots.md) - topic
* [RocksDB health per metadata DB](../topics/rocksdb-health.md) - topic

# Sources

* [SSTFilePruningMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/rocksdb-checkpoint-differ/src/main/java/org/apache/ozone/rocksdiff/SSTFilePruningMetrics.java)
* [RocksDBCheckpointDiffer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/rocksdb-checkpoint-differ/src/main/java/org/apache/ozone/rocksdiff/RocksDBCheckpointDiffer.java)
