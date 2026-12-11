---
type: Ozone Metric Group
title: DB checkpoint servlet
description: Checkpoint creation and streaming of the OM and SCM RocksDB checkpoint servlet, used by followers and Recon to bootstrap or sync from the leader. Reported by OM and SCM.
tags:
- om
- scm
- checkpoint
- bootstrap
- rocksdb
x-ozone-group: db_checkpoint
x-ozone-services:
- om
- scm
x-ozone-prefixes:
- db_checkpoint_metrics_
x-ozone-aliases:
- DB checkpoint
- dbCheckpoint
- checkpoint servlet
- bootstrap
- OM bootstrap
- RocksDB checkpoint
- checkpoint failure
- checkpoint time
- checkpoint streaming
- checkpoint tarball
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 6
  low_confidence: 0
  unresolved: 0
  never_update: 2
x-ozone-not:
- term: num_incremental_checkpoints or last_checkpoint_streaming_num_sst_excluded as data
  why: the SST exclusion list is never filled, so they stay 0
  instead: num_checkpoints
- term: last_checkpoint_* gauges as history
  why: they keep the value of the most recent request until the next one
  instead: read together with the increase() of num_checkpoints
x-ozone-prefer:
- For Recon sync from OM and SCM use recon_sync; this group is the serving side.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: DBCheckpointServlet
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/DBCheckpointServlet.java
  title: DBCheckpointServlet.java
- id: DBCheckpointMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/DBCheckpointMetrics.java
  title: DBCheckpointMetrics.java
---

# Overview

DBCheckpointMetrics is updated by DBCheckpointServlet when a client (an OM or SCM follower being bootstrapped, or Recon) requests the metadata DB checkpoint over HTTP. It counts checkpoints streamed, failed requests, and the time to create and stream the latest checkpoint. The OM and SCM both create it (OMMetrics, SCMMetrics); the OM inode-based servlet (dbCheckpointv2) updates none of these metrics. Series are per service instance.

# Use for
* Checkpoints served and failed per OM or SCM
* How long the last checkpoint took to create and stream
* Detect repeated bootstrap or full snapshot downloads

# Watch out
* Not: num_incremental_checkpoints or last_checkpoint_streaming_num_sst_excluded as data. Why: the SST exclusion list is never filled, so they stay 0. Instead: num_checkpoints.
* Not: last_checkpoint_* gauges as history. Why: they keep the value of the most recent request until the next one. Instead: read together with the increase() of num_checkpoints.
* Prefer: For Recon sync from OM and SCM use recon_sync; this group is the serving side.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `db_checkpoint_metrics_last_checkpoint_creation_time_taken` | gauge | ms | - | Gauge: milliseconds taken to create the most recent RocksDB checkpoint served by the DB checkpoint servlet (value comes from the checkpoint object, logged by RDBCheckpointManager in ms). Keeps its value until the next request. Set only by the base DBCheckpointServlet (OM /dbCheckpoint and SCM); the OM inode-based servlet never updates it. | Plot as is per service instance. Never rate(). | reviewed | DBCheckpointMetrics.java:39 |
| `db_checkpoint_metrics_last_checkpoint_streaming_num_sst_excluded` | gauge | count | - | Gauge: intended as the number of SST files left out of the most recent checkpoint tarball. In the current code it is always 0 because the exclusion list is never filled. | Plot as is per service instance. Never rate(). | reviewed | DBCheckpointMetrics.java:41 |
| `db_checkpoint_metrics_last_checkpoint_streaming_time_taken` | gauge | ms | - | Gauge: milliseconds taken to write the most recent checkpoint to the HTTP response stream. | Plot as is per service instance. Never rate(). | reviewed | DBCheckpointMetrics.java:40 |
| `db_checkpoint_metrics_num_checkpoint_fails` | counter | count | - | Counter: checkpoint requests that failed with an exception (HTTP 500). | increase() over the window; alert on > 0. | reviewed | DBCheckpointMetrics.java:44 |
| `db_checkpoint_metrics_num_checkpoints` | counter | count | - | Counter: checkpoints successfully streamed. Includes incremental ones. | increase()/rate() over the window. | reviewed | DBCheckpointMetrics.java:43 |
| `db_checkpoint_metrics_num_incremental_checkpoints` | counter | count | - | Counter: intended as checkpoints streamed with at least one SST file excluded. In the current code it never increments because the exclusion list is never filled. Counted after streaming succeeds, just before num_checkpoints. Part of `db_checkpoint_metrics_num_checkpoints`. | increase()/rate() over the window. | reviewed | DBCheckpointMetrics.java:45 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `db_checkpoint_metrics_last_checkpoint_streaming_num_sst_excluded` | Gauge: intended as the number of SST files left out of the most recent checkpoint tarball. In the current code it is always 0 because the exclusion list is never filled. |
| `db_checkpoint_metrics_num_incremental_checkpoints` | Counter: intended as checkpoints streamed with at least one SST file excluded. In the current code it never increments because the exclusion list is never filled. Counted after streaming succeeds, just before num_checkpoints. |

# Examples

* Checkpoints served in the last hour per instance (unit `short`)

```promql
sum by (instance) (increase(db_checkpoint_metrics_num_checkpoints[1h]))
```

* Checkpoint failures in the last hour (unit `short`)

```promql
sum by (component) (increase(db_checkpoint_metrics_num_checkpoint_fails[1h]))
```

* Last checkpoint creation time (unit `ms`)

```promql
max by (instance) (db_checkpoint_metrics_last_checkpoint_creation_time_taken)
```

* Last checkpoint streaming time (unit `ms`)

```promql
max by (instance) (db_checkpoint_metrics_last_checkpoint_streaming_time_taken)
```

# See also
* [Recon OM sync](recon_sync.md) - related group
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [RocksDB access counters](rdb_metrics.md) - related group
* [OM snapshot disk and defrag](om_snapshot.md) - related group
* [OM snapshots](../topics/om-snapshots.md) - topic

# Sources

* [DBCheckpointServlet.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/DBCheckpointServlet.java)
* [DBCheckpointMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/DBCheckpointMetrics.java)
