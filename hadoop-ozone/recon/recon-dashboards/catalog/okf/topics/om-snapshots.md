---
type: Ozone Monitoring Topic
title: OM snapshots
description: Ozone snapshot create, diff, delete, purge, defragmentation, SST pruning and checkpoint activity and disk usage; reported by each OM.
tags:
- om
- snapshot
- diff
- purge
- checkpoint
x-ozone-aliases:
- snapshot
- snapshot create
- snapshot diff
- snapshot delete
- snapshot purge
- defrag
- SST pruning
- checkpoint
- snapshot disk usage
- prune queue
x-ozone-groups:
  primary:
  - om_snapshot
  secondary:
  - sst_file
  - db_checkpoint
  - rdb_metrics
x-ozone-not:
- term: sum across OMs of snapshot create, delete, purge, set-property counters
  why: they are applied through Ratis and counted on every OM
  instead: max across OMs, or one OM
- term: snapshot directory gauges equal to 0 as no snapshots
  why: a failed refresh or missing directory also resets them to 0
  instead: check om_snapshot_directory_metrics_last_update_time
- term: sst_file ..._files_pruned_last as a total
  why: it holds only the most recent batch
  instead: increase() of files_pruned_total
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many snapshots exist, how many are deleted but not yet purged?
* How much disk do snapshots and the snapshot-diff SST backup use?
* Are snapshot create, delete or diff requests failing?
* Is snapshot defragmentation or SST pruning keeping up?
* How often are DB checkpoints served (bootstrap, Recon), and how long do they take?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Snapshot create, delete, diff, fails | `om_metrics_num_snapshot_creates`, `_num_snapshot_deletes`, `_num_snapshot_diff_jobs`, `_num_snapshot_create_fails` | [OM request counters](../metrics/om_metrics.md) | create/delete `max(rate())`; diff `sum` |
| Active and deleted snapshots | `om_metrics_num_snapshot_active`, `om_metrics_num_snapshot_deleted` | [OM request counters](../metrics/om_metrics.md) | `max(...)` gauge |
| Snapshot disk usage | `om_snapshot_directory_metrics_db_snapshots_dir_size`, `_sst_backup_dir_size`, `_num_snapshots` | [OM snapshot disk and defrag](../metrics/om_snapshot.md) | `max by (instance)` |
| Directory metrics freshness | `om_snapshot_directory_metrics_last_update_time` (epoch ms) | [OM snapshot disk and defrag](../metrics/om_snapshot.md) | `time() - max(...)/1000` |
| Purge and move-table-keys | `om_snapshot_internal_metrics_num_snapshot_purges`, `_purge_fails`, `_move_table_keys`, `_move_table_keys_fails` | [OM snapshot disk and defrag](../metrics/om_snapshot.md) | `max(increase())` |
| Defrag progress, failures | `om_snapshot_internal_metrics_num_snapshot_defrag`, `_defrag_fails`, `_defrag_snapshot_skipped` | [OM snapshot disk and defrag](../metrics/om_snapshot.md) | `increase()` per instance |
| SST pruning backlog | `sst_file_pruning_metrics_data_metadata_om_db_prune_queue_size`, `_files_pruned_total`, `_pruning_failures` | [OM snapshot SST pruning](../metrics/sst_file.md) | queue gauge; `increase()` |
| Checkpoints served | `db_checkpoint_metrics_num_checkpoints`, `_num_checkpoint_fails`, `_last_checkpoint_creation_time_taken` (ms) | [DB checkpoint servlet](../metrics/db_checkpoint.md) | `increase([1h])` with `{component="om"}` (SCM exports it too); last-value gauges |
| DB reads, WAL bytes to Recon | `rdb_metrics_num_db_key_gets`, `rdb_metrics_wal_update_data_size` | [RocksDB access counters](../metrics/rdb_metrics.md) | `sum by (instance) (rate(...{component="om"}[1m]))` |

# Panels to build
* Snapshots active and deleted (stat, `short`), snapshot directory size (timeseries, `bytes`).
* Create/delete/diff rates and failures (timeseries, `ops`).
* Defrag, purge and pruning counts per hour (bars, `short`), prune queue (timeseries).
* Checkpoints served per hour and last creation time (`short`, `ms`).

# Examples
* Snapshot directory size per OM
```promql
max by (instance) (om_snapshot_directory_metrics_db_snapshots_dir_size)
```
* Active snapshots
```promql
max(om_metrics_num_snapshot_active)
```
* Snapshots purged in the last hour
```promql
max(increase(om_snapshot_internal_metrics_num_snapshot_purges[1h]))
```
* Snapshots defragmented in the last hour per OM
```promql
sum by (instance) (increase(om_snapshot_internal_metrics_num_snapshot_defrag[1h]))
```
* SST prune queue
```promql
max by (instance) (sst_file_pruning_metrics_data_metadata_om_db_prune_queue_size)
```
* DB checkpoints served in the last hour
```promql
sum by (instance) (increase(db_checkpoint_metrics_num_checkpoints{component="om"}[1h]))
```

# Watch out
* `db_checkpoint_metrics_num_incremental_checkpoints` and `_last_checkpoint_streaming_num_sst_excluded` never update; use `num_checkpoints`.
* `num_snapshot_purges` counts requests; one request can purge several snapshots.
* Idle: no snapshots means flat counters and zero sizes, not broken panels.

# See also
* [OM key deletion lifecycle](om-key-deletion-lifecycle.md) - snapshot deleting services
* [RocksDB metrics](../metrics/rocksdb/index.md) - engine internals
