---
type: Ozone Metric Group
title: Replication Manager health
description: Container health counts, replication work queues, in-flight copies and replication commands of the SCM Replication Manager, for Ratis and EC containers. Reported by SCM, meaningful on the leader.
tags:
- scm
- replication
- container-health
- ec
- leader
x-ozone-group: replication_manager
x-ozone-services:
- recon
- scm
x-ozone-prefixes:
- replication_manager_metrics_
x-ozone-aliases:
- under-replicated
- over-replicated
- missing containers
- mis-replicated
- quasi-closed stuck
- replication queue
- in-flight replication
- replication commands
- EC reconstruction
- unhealthy containers
- replication manager
- RM
x-ozone-metrics: 60
x-ozone-review:
  reviewed: 60
  low_confidence: 0
  unresolved: 0
  never_update: 1
x-ozone-not:
- term: sum the health labels (under_replicated + missing + ...) as a total of bad containers
  why: labels can overlap, a container may carry several
  instead: chart each label as its own line
- term: sum across SCMs
  why: only the leader runs Replication Manager; a former leader keeps its last report and a follower that never led reports 0
  instead: use the leader SCM series; max across SCMs is fine for counters and queue sizes, but for state and health gauges a stale former-leader value can win
- term: unhealthy_containers as the count of all unhealthy containers
  why: it counts only containers whose UNHEALTHY replicas are needed to reach the replica count
  instead: under_replicated_containers, missing_containers and the other labels
x-ozone-prefer:
- For SCM container counts and report processing outside Replication Manager runs use scm_container; for Recon's own container health task use container_health.
- For the datanode side of replication commands (queue, running tasks) use replication_supervisor.
- For EC reconstruction work on the datanode use ec_reconstruction.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ReplicationManagerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/replication/ReplicationManagerMetrics.java
  title: ReplicationManagerMetrics.java
---

# Overview

ReplicationManagerMetrics is updated by ReplicationManager and its handlers on the SCM leader. Each Replication Manager run builds a container report; the container state gauges (open, closed, quasi_closed, ...) and the health labels (under_replicated, missing, mis_replicated, ...) are read from that report when metrics are snapshotted, so they are only as fresh as the last run. Queue sizes and in-flight gauges are read live from the queues and ContainerReplicaPendingOps. The *_total counters count commands sent, replicas created or deleted, timeouts, deferrals and partial-fix events, with separate counters for EC. Replication Manager runs on the leader only (from code reading, not tested live). Recon also exports these names, but ReconReplicationManager overrides processAll() and never stores its report in the parent, so the container state and health gauges stay 0 on Recon.

# Use for
* How many containers are under-replicated, over-replicated, missing or mis-replicated
* Replication backlog: queue sizes and in-flight copies and deletes
* Replication and delete commands sent per second, Ratis versus EC
* Replica create or delete timeouts and deferred commands (datanodes too busy)
* EC reconstruction in flight versus the global limit
* Container counts by lifecycle state (open, closing, closed, quasi-closed, deleting)

# Watch out
* Not: sum the health labels (under_replicated + missing + ...) as a total of bad containers. Why: labels can overlap, a container may carry several. Instead: chart each label as its own line.
* Not: sum across SCMs. Why: only the leader runs Replication Manager; a former leader keeps its last report and a follower that never led reports 0. Instead: use the leader SCM series; max across SCMs is fine for counters and queue sizes, but for state and health gauges a stale former-leader value can win.
* Not: unhealthy_containers as the count of all unhealthy containers. Why: it counts only containers whose UNHEALTHY replicas are needed to reach the replica count. Instead: under_replicated_containers, missing_containers and the other labels.
* Prefer: For SCM container counts and report processing outside Replication Manager runs use scm_container; for Recon's own container health task use container_health.
* Prefer: For the datanode side of replication commands (queue, running tasks) use replication_supervisor.
* Prefer: For EC reconstruction work on the datanode use ec_reconstruction.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `replication_manager_metrics_closed_containers` | gauge | count | - | Count of containers in the CLOSED lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_closing_containers` | gauge | count | - | Count of containers in the CLOSING lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_delete_container_cmds_deferred_total` | counter | count | - | Delete-container commands not sent because the target datanode had too many pending commands. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:548 |
| `replication_manager_metrics_deleted_containers` | gauge | count | - | Count of containers in the DELETED lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_deleting_containers` | gauge | count | - | Count of containers in the DELETING lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_deletion_cmds_sent_total` | counter | count | - | Delete-container-replica commands sent to datanodes (Ratis; EC has its own counter). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:794 |
| `replication_manager_metrics_ec_decommission_reconstruction_fallback_insufficient_sources_total` | counter | count | - | Times EC decommission recovery fell back to 1-1 replication because too few non-decommissioning data sources existed. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:495 |
| `replication_manager_metrics_ec_decommission_reconstruction_fallback_no_op_total` | counter | count | - | Times EC decommission reconstruction was attempted but no command was sent. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:515 |
| `replication_manager_metrics_ec_decommission_reconstruction_fallback_target_overloaded_total` | counter | count | - | Times EC decommission recovery fell back to 1-1 replication because reconstruction was throttled on target datanodes. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:520 |
| `replication_manager_metrics_ec_deletion_cmds_sent_total` | counter | count | - | EC replica delete commands sent. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:179 |
| `replication_manager_metrics_ec_partial_reconstruction_critical_total` | counter | count | - | Times partial EC reconstruction was used because too few nodes were available and reconstruction was critical. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:429 |
| `replication_manager_metrics_ec_partial_reconstruction_none_overloaded_total` | counter | count | - | Times partial EC reconstruction was used because too few nodes were available, in every case other than overloaded nodes with critical recovery (that case is counted by ec_partial_reconstruction_critical_total). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:431 |
| `replication_manager_metrics_ec_partial_reconstruction_skipped_total` | counter | count | - | Times partial EC reconstruction was needed because nodes are overloaded, but skipped since redundancy was still sufficient. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:343 |
| `replication_manager_metrics_ec_partial_replication_for_mis_replication_total` | counter | count | - | Times a mis-replicated EC container was only partially fixed because too few nodes were available. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:190 |
| `replication_manager_metrics_ec_partial_replication_for_out_of_service_replicas_total` | counter | count | - | Times EC replicas of decommissioning or maintenance nodes were not all copied because too few nodes were available. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:596 |
| `replication_manager_metrics_ec_reconstruction_cmds_deferred_total` | counter | count | - | EC reconstruct commands not sent because the target datanodes had too many pending commands or the global EC reconstruction limit was reached. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:621 |
| `replication_manager_metrics_ec_reconstruction_cmds_sent_total` | counter | count | - | EC reconstruction commands sent. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:182 |
| `replication_manager_metrics_ec_reconstruction_decommission_triggered_total` | counter | count | - | EC reconstruction commands sent for decommission recovery because a decommissioning source datanode was highly loaded. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:512 |
| `replication_manager_metrics_ec_reconstruction_global_limit` | gauge | count | - | Configured maximum of in-flight EC reconstruction commands cluster-wide; 0 means unlimited. A config value, not a measurement. | Gauge: plot as a threshold line against inflight_ec_reconstruction. 0 means no limit. | reviewed | ReplicationManagerMetrics.java:449 |
| `replication_manager_metrics_ec_reconstruction_global_limit_reached_total` | counter | count | - | Times EC decommission recovery fell back to 1-1 replication because the global reconstruction limit was reached. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:502 |
| `replication_manager_metrics_ec_replica_create_timeout_total` | counter | count | - | EC replica ADD operations that timed out. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:191 |
| `replication_manager_metrics_ec_replica_delete_timeout_total` | counter | count | - | EC replica DELETE operations that timed out. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:194 |
| `replication_manager_metrics_ec_replicas_created_total` | counter | count | - | EC replicas confirmed created (pending ADD completed). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:202 |
| `replication_manager_metrics_ec_replicas_deleted_total` | counter | count | - | EC replicas confirmed deleted. Snapshotted twice in getMetrics, which is harmless. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:189 |
| `replication_manager_metrics_ec_replication_cmds_sent_total` | counter | count | - | EC replicate commands sent. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:176 |
| `replication_manager_metrics_empty_containers` | gauge | count | - | Containers whose replicas are all empty, or closed containers with no keys and no replicas, as labelled by the last Replication Manager run. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_healthy_containers` | gauge | count | - | Label HEALTHY. The enum documents that no handler ever sets it, so this is always 0. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_inflight_deletion` | gauge | count | - | Pending Ratis replica DELETE operations tracked by ContainerReplicaPendingOps. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:408 |
| `replication_manager_metrics_inflight_ec_deletion` | gauge | count | - | Pending EC replica DELETE operations tracked by ContainerReplicaPendingOps. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:496 |
| `replication_manager_metrics_inflight_ec_reconstruction` | gauge | count | - | Number of EC reconstruction commands currently in flight cluster-wide, from the global reconstruction tracker. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:283 |
| `replication_manager_metrics_inflight_ec_replication` | gauge | count | - | Pending EC replica ADD operations (replication and reconstruction) tracked by ContainerReplicaPendingOps. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:490 |
| `replication_manager_metrics_inflight_replication` | gauge | count | - | Pending Ratis replica ADD operations tracked by ContainerReplicaPendingOps (copies in progress). | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:398 |
| `replication_manager_metrics_mis_replicated_containers` | gauge | count | - | Containers with enough replicas whose placement breaks the placement policy, for example too few racks. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_missing_containers` | gauge | count | - | Containers with no replicas (closed Ratis with keys, closing), or EC containers with fewer distinct replica indexes than data blocks. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_missing_under_replicated_containers` | gauge | count | - | EC only. Like missing, but an index exists only on an offline node (decommissioning or maintenance), so Replication Manager can still copy it. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_open_containers` | gauge | count | - | Count of containers in the OPEN lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_open_containers_without_pipeline` | gauge | count | - | Open containers whose pipeline SCM cannot find. Replication Manager closes them. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_open_unhealthy_containers` | gauge | count | - | Open containers with a pipeline where a replica is not OPEN. Replication Manager closes them. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_over_replicated_containers` | gauge | count | - | Containers with more healthy replicas than needed (or more total replicas including unhealthy ones deletable by Replication Manager). | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_over_replicated_queue_size` | gauge | count | - | Containers currently in the over-replicated queue of Replication Manager, waiting to be processed. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:288 |
| `replication_manager_metrics_partial_replication_for_mis_replication_total` | counter | count | - | Times a mis-replicated Ratis container was only partially fixed because too few nodes were available. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:192 |
| `replication_manager_metrics_partial_replication_total` | counter | count | - | Times Ratis replication was only partial: under-replication handlers found too few targets or had overloaded sources, or the quasi-closed-stuck over-replication handler sent only some delete commands because nodes were overloaded. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:162 |
| `replication_manager_metrics_pending_replication_limit_reached_total` | counter | count | - | Times under-replication processing paused because the cluster in-flight replication limit was reached (UnhealthyReplicationProcessor). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:105 |
| `replication_manager_metrics_quasi_closed_containers` | gauge | count | - | Count of containers in the QUASI_CLOSED lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_quasi_closed_stuck_missing_containers` | gauge | count | - | Ratis QUASI_CLOSED containers with no replicas. Part of `replication_manager_metrics_stuck_quasi_closed_containers`. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_quasi_closed_stuck_over_replicated_containers` | gauge | count | - | Stuck quasi-closed containers where an origin has more in-service replicas than Replication Manager keeps per origin. Part of `replication_manager_metrics_stuck_quasi_closed_containers`. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_quasi_closed_stuck_under_replicated_containers` | gauge | count | - | Stuck quasi-closed containers where an origin has fewer in-service replicas than Replication Manager keeps per origin. Part of `replication_manager_metrics_stuck_quasi_closed_containers`. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_recovering_containers` | gauge | count | - | Count of containers in the RECOVERING lifecycle state, from the last Replication Manager report. Set at snapshot time from the report, so it is only as fresh as the last Replication Manager run. SCM leader only is meaningful. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Do not rate(). | reviewed | ReplicationManagerMetrics.java:107-114 |
| `replication_manager_metrics_replica_create_timeout_total` | counter | count | - | Ratis replica ADD operations that timed out before completing. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:317 |
| `replication_manager_metrics_replica_delete_timeout_total` | counter | count | - | Ratis replica DELETE operations that timed out before completing. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:323 |
| `replication_manager_metrics_replicas_created_total` | counter | count | - | Ratis replicas confirmed created (pending ADD completed). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:204 |
| `replication_manager_metrics_replicas_deleted_total` | counter | count | - | Ratis replicas confirmed deleted (pending DELETE completed). | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:225 |
| `replication_manager_metrics_replicate_container_cmds_deferred_total` | counter | count | - | Replicate-container commands not sent because all source datanodes had too many pending commands. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:579 |
| `replication_manager_metrics_replication_cmds_sent_total` | counter | count | - | Ratis replicate-container commands sent to datanodes. | Counter: rate() or increase() over a window. Only the leader SCM increments it; sum across SCMs is fine. | reviewed | ReplicationManagerMetrics.java:817 |
| `replication_manager_metrics_stuck_quasi_closed_containers` | gauge | count | - | Ratis QUASI_CLOSED containers that Replication Manager cannot force close (label QUASI_CLOSED_STUCK). The more specific quasi_closed_stuck_* labels are counted in addition to this one for the same container. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_under_replicated_containers` | gauge | count | - | Containers with fewer healthy replicas than required (EC: some index has no healthy in-service replica). See also under_replicated_queue_size. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_under_replicated_queue_size` | gauge | count | - | Containers currently in the under-replicated queue of Replication Manager, waiting to be processed. | Gauge read at snapshot time: plot as is, or max across SCMs (only the leader is active). Do not rate(). | reviewed | ReplicationManagerMetrics.java:286 |
| `replication_manager_metrics_unhealthy_containers` | gauge | count | - | Containers where UNHEALTHY replicas are needed to reach the replica count; Replication Manager sends no command for them. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_unhealthy_over_replicated_containers` | gauge | count | - | Containers with extra UNHEALTHY replicas that Replication Manager should delete. | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |
| `replication_manager_metrics_unhealthy_under_replicated_containers` | gauge | count | - | Containers that need a new copy because of UNHEALTHY replicas (Replication Manager copies an unhealthy replica). | Gauge: plot as is. Use only the leader SCM series: a former leader keeps its last report and a follower that never led reports 0, so max or sum across SCMs can be stale. Labels can overlap, so do not add different labels together. Do not rate(). Non-zero for bad states is worth alerting on. | reviewed | ReplicationManagerMetrics.java:116-120 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `replication_manager_metrics_healthy_containers` | Label HEALTHY. The enum documents that no handler ever sets it, so this is always 0. |

# Examples

* Under-replicated containers (use max across SCMs) (unit `short`)

```promql
max(replication_manager_metrics_under_replicated_containers)
```

* Missing containers (use max across SCMs) (unit `short`)

```promql
max(replication_manager_metrics_missing_containers)
```

* Replication commands sent per second, Ratis (use max across SCMs) (unit `ops`)

```promql
max(rate(replication_manager_metrics_replication_cmds_sent_total[5m]))
```

* In-flight EC reconstruction vs global limit, 0 = unlimited (use max across SCMs) (unit `short`)

```promql
max by (__name__) ({__name__=~"replication_manager_metrics_(inflight_ec_reconstruction|ec_reconstruction_global_limit)"})
```

# See also
* [Recon container health task](container_health.md) - related group
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [EC container reconstruction](ec_reconstruction.md) - related group
* [Datanode decommission progress](node_decommission.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [SCM container balancer](../topics/scm-container-balancer.md) - topic
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic

# Sources

* [ReplicationManagerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/replication/ReplicationManagerMetrics.java)
