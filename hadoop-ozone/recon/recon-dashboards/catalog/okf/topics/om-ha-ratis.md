---
type: Ozone Monitoring Topic
title: OM HA, leader and Ratis health
description: Which Ozone Manager is the leader, failovers, commit index lag between OMs, Ratis write latency and the OM double buffer; reported by each OM (component="om").
tags:
- om
- ha
- ratis
- leader
- failover
x-ozone-aliases:
- OM leader
- OM failover
- OM leader election
- OM HA
- OM follower lag
- commit index
- OM Ratis latency
- double buffer
- split brain
- stuck OM
- replication lag
x-ozone-groups:
  primary:
  - omha_metrics
  - ratis_server
  secondary:
  - ratis_leader
  - ratis_log
  - ozone_manager
x-ozone-not:
- term: ratis_* metrics without component="om"
  why: OM, SCM and DataNode export the same Ratis metric names
  instead: always filter component="om"
- term: sum or rate of ratis_leader_election_electionCount to find the leader
  why: it only counts elections this server completed
  instead: omha_metrics_ozone_manager_ha_leader_state, and increase() for election count
- term: sum of ozone_manager_double_buffer_metrics counters across OMs
  why: every OM flushes each Ratis log entry, so a sum triples them
  instead: max across OMs
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Which OM is the leader now, and are there exactly one?
* Did the OM leader change recently, and how often?
* Is a follower OM behind on commit index?
* How slow are OM Ratis writes and log appends or fsyncs?
* Is the OM double buffer flushing slowly?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Leader (1) per OM | `omha_metrics_ozone_manager_ha_leader_state` | [OM HA leader state](../metrics/omha_metrics.md) | `max by (nodeid) (...)`; `sum(...)` should be 1 |
| Raft write rate, latency | `ratis_server_clientWriteRequest_count`, `ratis_server_clientWriteRequest` | [Ratis server requests](../metrics/ratis_server.md) | rate per instance; `quantile="0.99"` per node, unit `s` |
| Commit index per peer | `ratis_server_peerCommitIndex` (label `follower`) | [Ratis server requests](../metrics/ratis_server.md) | `max by (follower)`; lag = max minus each |
| Follower silent time (leader only) | `ratis_server_om1_lastHeartbeatElapsedTime` (one series per follower) | [Ratis server requests](../metrics/ratis_server.md) | `max` of series, unit `ns` |
| Pending requests, failed writes | `ratis_server_numPendingRequestInQueue`, `_numFailedClientWriteOnServer` | [Ratis server requests](../metrics/ratis_server.md) | gauge; `increase()` |
| Elections, timeouts, leader silence | `ratis_leader_election_electionCount`, `_timeoutCount`, `_lastLeaderElapsedTime` | [Ratis leader election](../metrics/ratis_leader.md) | `increase([1h])`; ms gauge per instance |
| Log append and fsync | `ratis_log_worker_appendEntryLatency`, `ratis_log_worker_syncTime` | [Ratis log write path](../metrics/ratis_log.md) | `quantile="0.99"` per node, unit `s` |
| Follower match index | `ratis_log_appender_follower_match_index` | [Ratis log write path](../metrics/ratis_log.md) | leader only; leader index minus match |
| Double buffer flush | `ozone_manager_double_buffer_metrics_flush_time_avg_time`, `_total_num_of_flushed_transactions` | [OM double buffer and Recon sync](../metrics/ozone_manager.md) | avg per OM; counter `max(rate())` |

# Panels to build
* Leader per OM and leader count (stat, `short`, alert if not 1); elections in the last hour (stat).
* Commit index lag per OM (`short`), follower heartbeat age (`ns`).
* Raft write, log fsync p99 (`s`); double buffer flush (`ms`).

# Examples
* Leader state per OM (1 = leader)
```promql
max by (nodeid) (omha_metrics_ozone_manager_ha_leader_state)
```
* Number of leaders (should be 1)
```promql
sum(omha_metrics_ozone_manager_ha_leader_state)
```
* Elections per OM in the last hour
```promql
max by (instance) (increase(ratis_leader_election_electionCount{component="om"}[1h]))
```
* Commit index lag of each OM behind the highest
```promql
scalar(max(ratis_server_peerCommitIndex{component="om"})) - max by (follower) (ratis_server_peerCommitIndex{component="om"})
```
* Raft write latency p99 per OM
```promql
max by (instance) (ratis_server_clientWriteRequest{component="om",quantile="0.99"})
```
* Raft log fsync p99 per OM
```promql
max by (instance) (ratis_log_worker_syncTime{component="om",quantile="0.99"})
```
* Double buffer commit time per OM
```promql
max by (instance) (ozone_manager_double_buffer_metrics_flush_time_avg_time)
```

# Watch out
* `lastHeartbeatElapsedTime` and `ratis_log_appender_follower_*` exist only on the leader; followers show no series.
* Ratis timers are in seconds; the heartbeat gauge is in nanoseconds.
* Each OM reports `peerCommitIndex` for itself and (leader) its peers; use `max by (follower)` so the leader's view wins.
* Idle: flat counters and commit index are not a stall.

# See also
* [OM request rates and latency](om-request-rates-latency.md) - client-visible effect of slow Ratis
* [Ratis gRPC](../metrics/ratis_grpc.md) - leader to follower AppendEntries latency
