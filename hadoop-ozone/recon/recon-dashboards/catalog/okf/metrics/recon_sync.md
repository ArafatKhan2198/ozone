---
type: Ozone Metric Group
title: Recon OM sync
description: How Recon pulls the OM database, by delta updates and by full snapshot download, with counts, latency, bytes and failures; reported by Recon.
tags:
- recon
- om-sync
- snapshot
- delta
- latency
x-ozone-group: recon_sync
x-ozone-services:
- recon
x-ozone-prefixes:
- recon_sync_metrics_
x-ozone-aliases:
- Recon sync
- OM DB sync
- delta updates
- getDBUpdates
- full snapshot
- OM DB snapshot download
- Recon out of sync
- Recon lag
- delta fetch
- delta apply
- Recon OM DB
x-ozone-metrics: 11
x-ozone-review:
  reviewed: 11
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: delta_data_fetch_size or snapshot_size_bytes as the size of the last fetch
  why: both are running totals
  instead: rate() or increase() over the window
- term: delta_fetch_failures as all failed fetches
  why: an RPC that throws is not counted
  instead: also watch the Recon log and delta_fetch_success going flat
- term: rate() on delta_apply_duration avg_time
  why: avg_time is a gauge of the last interval
  instead: plot as is; rate() only the num_ops
x-ozone-prefer:
- For what Recon tasks do after the data is applied use recon_task.
- For OM snapshot data served to Recon on the OM side use db_checkpoint.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OzoneManagerServiceProviderImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/spi/impl/OzoneManagerServiceProviderImpl.java
  title: OzoneManagerServiceProviderImpl.java
---

# Overview

ReconSyncMetrics is updated by OzoneManagerServiceProviderImpl in Recon. Each sync cycle fetches delta updates from OM with the getDBUpdates RPC (delta_fetch_*), applies them to the Recon OM DB (delta_apply_*), and falls back to a full OM DB snapshot download (full_db_*, snapshot_*) when the delta cannot be used. Fetch outcomes are split into success (valid result with sequence number) and failures (null result or sequence -1); an RPC that throws is in neither. Byte totals (delta_data_fetch_size, snapshot_size_bytes) are running totals, not per-fetch sizes. Recon is a single instance.

# Use for
* Delta fetch and apply rate and latency
* Delta fetch failure ratio
* How often Recon falls back to a full OM DB snapshot
* Bytes pulled from OM per second
* Snapshot download failures

# Watch out
* Not: delta_data_fetch_size or snapshot_size_bytes as the size of the last fetch. Why: both are running totals. Instead: rate() or increase() over the window.
* Not: delta_fetch_failures as all failed fetches. Why: an RPC that throws is not counted. Instead: also watch the Recon log and delta_fetch_success going flat.
* Not: rate() on delta_apply_duration avg_time. Why: avg_time is a gauge of the last interval. Instead: plot as is; rate() only the num_ops.
* Prefer: For what Recon tasks do after the data is applied use recon_task.
* Prefer: For OM snapshot data served to Recon on the OM side use db_checkpoint.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `recon_sync_metrics_delta_apply_duration` | rate | ms | avg_time, num_ops | Time in ms to apply one fetch of OM DB delta updates to the Recon OM DB (wait for deltaApplyLock, write-batch iterate and commit). Sampled only when the apply succeeds, once per successful delta fetch, including fetches that returned zero updates. | num_ops: rate()/increase(). avg_time: plot as is, weight by the num_ops rate when combining; never rate() it. | reviewed | OzoneManagerServiceProviderImpl.java:719 |
| `recon_sync_metrics_delta_apply_failures` | counter | count | - | Number of delta applies that threw RocksDBException or IOException while applying OM updates to the Recon OM DB. | increase() or rate(). Alert on any increase. | reviewed | OzoneManagerServiceProviderImpl.java:724 |
| `recon_sync_metrics_delta_data_fetch_size` | counter | bytes | - | Total bytes of delta update data fetched from OM (sum of the byte arrays), added only when a fetch returned updates. Despite the name it is a running total, not a per-fetch size. | rate() for bytes per second fetched from OM. | reviewed | OzoneManagerServiceProviderImpl.java:696 |
| `recon_sync_metrics_delta_fetch_duration` | rate | ms | avg_time, num_ops | Time in ms for the getDBUpdates RPC to OM. Sampled when the RPC returns, including a response that counts as a failure; not sampled if the RPC throws. | num_ops: rate()/increase(). avg_time: plot as is, weight by num_ops rate across instances; never rate() it. | reviewed | OzoneManagerServiceProviderImpl.java:677 |
| `recon_sync_metrics_delta_fetch_failures` | counter | count | - | Number of delta fetches where OM returned a null result or sequence number -1. An RPC that throws is not counted here. | increase() or rate(). Alert on any sustained increase. | reviewed | OzoneManagerServiceProviderImpl.java:728 |
| `recon_sync_metrics_delta_fetch_success` | counter | count | - | Number of delta fetches where OM returned a valid result with a sequence number. | rate() or increase(). Compare with failures as a ratio. | reviewed | OzoneManagerServiceProviderImpl.java:685 |
| `recon_sync_metrics_full_db_fetch_requests` | counter | count | - | Number of times Recon started a full OM DB snapshot fetch. | increase() or rate(). Frequent increases mean delta sync fell behind. | reviewed | OzoneManagerServiceProviderImpl.java:547 |
| `recon_sync_metrics_full_db_request_latency` | rate | ms | avg_time, num_ops | Time in ms to obtain the full OM DB snapshot from OM (download, before it is loaded). Sampled for every full fetch, including failed ones. | num_ops: rate()/increase(). avg_time: plot as is; never rate() it. | reviewed | OzoneManagerServiceProviderImpl.java:555 |
| `recon_sync_metrics_snapshot_download_failures` | counter | count | - | Number of full snapshot attempts that failed: null snapshot, null checkpoint location, or IOException while loading it into the Recon OM DB. | increase() or rate(). Alert on any increase. | reviewed | OzoneManagerServiceProviderImpl.java:560 |
| `recon_sync_metrics_snapshot_download_success` | counter | count | - | Number of full OM DB snapshots that were downloaded and loaded into Recon successfully. | increase() or rate(). | reviewed | OzoneManagerServiceProviderImpl.java:582 |
| `recon_sync_metrics_snapshot_size_bytes` | counter | bytes | - | Total bytes of OM DB snapshot directories fetched. Added just before the snapshot is loaded, so a snapshot that then fails to load is still counted. Running total, not the size of the last snapshot. | increase() for bytes fetched in a window. Last snapshot size is not available from this. | reviewed | OzoneManagerServiceProviderImpl.java:577 |

# Examples

* Delta fetches per second, success vs failure (unit `ops`)

```promql
label_replace(sum(rate(recon_sync_metrics_delta_fetch_success[5m])), "result", "success", "", "") or label_replace(sum(rate(recon_sync_metrics_delta_fetch_failures[5m])), "result", "failure", "", "")
```

* Delta fetch latency (unit `ms`)

```promql
max(recon_sync_metrics_delta_fetch_duration_avg_time)
```

* Bytes fetched from OM per second (unit `Bps`)

```promql
sum(rate(recon_sync_metrics_delta_data_fetch_size[5m]))
```

* Full OM DB snapshot fetches in the selected range (unit `short`)

```promql
sum(increase(recon_sync_metrics_full_db_fetch_requests[$__range]))
```

# See also
* [Recon task processing](recon_task.md) - related group
* [DB checkpoint servlet](db_checkpoint.md) - related group
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic

# Sources

* [OzoneManagerServiceProviderImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/spi/impl/OzoneManagerServiceProviderImpl.java)
