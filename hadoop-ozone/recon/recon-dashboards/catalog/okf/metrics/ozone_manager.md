---
type: Ozone Metric Group
title: OM double buffer and Recon sync
description: OM double buffer flush batching to RocksDB on each OM, and Recon's OM delta and full snapshot sync progress and lag reported by Recon.
tags:
- om
- double-buffer
- recon
- sync
- rocksdb
x-ozone-group: ozone_manager
x-ozone-services:
- om
- recon
x-ozone-prefixes:
- ozone_manager_double_
- ozone_manager_sync_
x-ozone-aliases:
- double buffer
- OM flush
- OM DB flush
- flush batch size
- Recon lag
- Recon sync lag
- sequence number lag
- delta request
- Recon full snapshot
- Recon falling behind
- OM transactions per flush
x-ozone-metrics: 14
x-ozone-review:
  reviewed: 14
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum() of double buffer counters across the 3 OMs
  why: every OM applies and flushes each Ratis log entry, so the counters are equal on every OM and a sum triples them
  instead: max across OMs, or one OM
- term: rate() on max_number_of_transactions_flushed_in_one_iteration
  why: typed counter but it is a high-water mark
  instead: plot as is
- term: sequence_number_lag = 0 as proof Recon is in sync
  why: it is also set to 0 when the delta fetch failed
  instead: check num_delta_requests_failed too
x-ozone-prefer:
- For Recon sync timing and download details use recon_sync; this group has only the OM sequence lag and delta counts.
- For per-step request latency inside the OM use om_performance.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OzoneManagerDoubleBufferMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerDoubleBufferMetrics.java
  title: OzoneManagerDoubleBufferMetrics.java
- id: OzoneManagerSyncMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/OzoneManagerSyncMetrics.java
  title: OzoneManagerSyncMetrics.java
- id: OzoneManagerServiceProviderImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/spi/impl/OzoneManagerServiceProviderImpl.java
  title: OzoneManagerServiceProviderImpl.java
- id: OzoneManagerDoubleBuffer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerDoubleBuffer.java
  title: OzoneManagerDoubleBuffer.java
---

# Overview

ozone_manager_double_buffer_metrics_* come from OzoneManagerDoubleBufferMetrics, updated by OzoneManagerDoubleBuffer on every OM each time a batch of applied transactions is committed to RocksDB: flush time, batch size and totals. ozone_manager_sync_metrics_* come from OzoneManagerSyncMetrics, updated by OzoneManagerServiceProviderImpl inside Recon (not the OM) while it pulls delta updates or a full OM DB snapshot; its sequence_number_lag is OM latest sequence number minus Recon's.

# Use for
* OM write pressure: flush rate and transactions per flush
* Time to commit one double buffer batch to RocksDB
* How far Recon is behind the OM DB (sequence number lag)
* Recon falling back to full snapshots, or failing delta requests

# Watch out
* Not: sum() of double buffer counters across the 3 OMs. Why: every OM applies and flushes each Ratis log entry, so the counters are equal on every OM and a sum triples them. Instead: max across OMs, or one OM.
* Not: rate() on max_number_of_transactions_flushed_in_one_iteration. Why: typed counter but it is a high-water mark. Instead: plot as is.
* Not: sequence_number_lag = 0 as proof Recon is in sync. Why: it is also set to 0 when the delta fetch failed. Instead: check num_delta_requests_failed too.
* Prefer: For Recon sync timing and download details use recon_sync; this group has only the OM sequence lag and delta counts.
* Prefer: For per-step request latency inside the OM use om_performance.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ozone_manager_double_buffer_metrics_avg_flush_transactions_in_one_iteration` | gauge | count | - | Mean number of transactions per flush of the OM double buffer: total flushed transactions divided by total flush operations since start. Updated after every flush. | Plot as is per OM. Use max or avg across OMs. Long-run average, so it reacts slowly; for recent batch size use rate(total_num_of_flushed_transactions)/rate(total_num_of_flush_operations). | reviewed | OzoneManagerDoubleBufferMetrics.java:96 |
| `ozone_manager_double_buffer_metrics_flush_time` | rate | ms | avg_time, num_ops | Time to commit one double buffer batch to RocksDB (commitBatchOperation), measured with Time.monotonicNow around the commit. | Use num_ops with rate(). avg_time is a gauge: plot as is, never rate(); combine OMs weighted by rate of num_ops. It stays at its old value while idle. | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_double_buffer_metrics_max_number_of_transactions_flushed_in_one_iteration` | gauge | count | - | Largest number of transactions flushed in one double buffer iteration since start. Declared as a counter but adjusted up to the new max only when a bigger batch is seen, so it behaves like a high-water mark. | Plot as is per OM (max across OMs). Do not use rate(); it only rises (resets to 0 on restart) although typed counter. | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_double_buffer_metrics_queue_size_avg_size` | gauge | count | - | Mean number of transactions in the double buffer batch (queue size) over the last publish interval that had samples. One sample is added per flush. | Plot as is per OM. Keeps its old value while idle. Never rate(). | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_double_buffer_metrics_queue_size_num_ops` | counter | ops | - | Number of queue size samples taken; one per flush, so it equals the number of double buffer flushes since start. | rate() gives flushes per second. Every OM flushes each Ratis entry, so all OMs report the same value; use max, not sum. | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_double_buffer_metrics_total_num_of_flush_operations` | counter | ops | - | Total number of double buffer flush iterations since start. | rate() or increase(). Sum or per OM. | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_double_buffer_metrics_total_num_of_flushed_transactions` | counter | count | - | Total number of transactions written by double buffer flushes since start. | rate() gives transactions per second committed to the OM DB; every OM flushes each Ratis entry, so all OMs report the same value; use max, not sum. | reviewed | OzoneManagerDoubleBufferMetrics.java |
| `ozone_manager_sync_metrics_average_num_updates_in_delta_request` | gauge | count | - | Recon: total updates received in OM delta requests divided by the number of delta requests that returned at least one update. Recomputed each time a non-empty delta arrives. | Plot as is on Recon. Reflects the whole run, not a recent window. | reviewed | OzoneManagerSyncMetrics.java:89 |
| `ozone_manager_sync_metrics_num_delta_requests_failed` | counter | ops | - | Recon: number of OM delta (DB updates) requests that failed. | increase() or rate() on Recon; alert on any increase. | reviewed | OzoneManagerSyncMetrics.java |
| `ozone_manager_sync_metrics_num_non_zero_delta_requests` | counter | ops | - | Recon: number of OM delta requests whose response had at least one update. | rate() or increase() on Recon. | reviewed | OzoneManagerSyncMetrics.java:89 |
| `ozone_manager_sync_metrics_num_snapshot_requests` | counter | ops | - | Recon: number of full OM DB snapshot requests made, normally on first start or when the delta cannot be served. | increase() on Recon; a rising value means Recon keeps falling back to full snapshots. | reviewed | OzoneManagerSyncMetrics.java |
| `ozone_manager_sync_metrics_num_snapshot_requests_failed` | counter | ops | - | Recon: number of OM snapshot requests that failed. | increase() on Recon; alert on any increase. | reviewed | OzoneManagerSyncMetrics.java |
| `ozone_manager_sync_metrics_num_updates_in_delta_total` | counter | count | - | Recon: total number of RocksDB write batches (updates) received from OM through delta requests since start. | rate() on Recon gives sync throughput. | reviewed | OzoneManagerSyncMetrics.java:89 |
| `ozone_manager_sync_metrics_sequence_number_lag` | gauge | count | - | Recon: OM DB latest sequence number minus Recon's current OM DB sequence number, set after each delta sync (0 if the delta fetch failed). | Plot as is on Recon; sustained growth means Recon is falling behind OM. A 0 can also mean the fetch failed. | reviewed | OzoneManagerSyncMetrics.java:125 |

# Examples

* Double buffer flushes per second (single OM) (unit `ops`)

```promql
max(rate(ozone_manager_double_buffer_metrics_total_num_of_flush_operations[1m]))
```

* Transactions flushed per second (single OM) (unit `ops`)

```promql
max(rate(ozone_manager_double_buffer_metrics_total_num_of_flushed_transactions[1m]))
```

* Double buffer commit time per OM (unit `ms`)

```promql
max by (instance) (ozone_manager_double_buffer_metrics_flush_time_avg_time)
```

* Recon OM sequence number lag (unit `short`)

```promql
max(ozone_manager_sync_metrics_sequence_number_lag)
```

# See also
* [OM request latency breakdown](om_performance.md) - related group
* [Recon OM sync](recon_sync.md) - related group
* [OM request counters](om_metrics.md) - related group
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [OM HA, leader and Ratis health](../topics/om-ha-ratis.md) - topic

# Sources

* [OzoneManagerDoubleBufferMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerDoubleBufferMetrics.java)
* [OzoneManagerSyncMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/OzoneManagerSyncMetrics.java)
* [OzoneManagerServiceProviderImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/spi/impl/OzoneManagerServiceProviderImpl.java)
* [OzoneManagerDoubleBuffer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerDoubleBuffer.java)
