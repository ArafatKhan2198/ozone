---
type: Ozone Monitoring Topic
title: Ratis consensus health (OM, SCM, DataNode)
description: Ratis leader elections, follower replication lag, log append and sync latency and client write latency for OM, SCM and DataNode Raft groups; always filter by the component label.
tags:
- ratis
- raft
- leader
- election
- lag
x-ozone-aliases:
- Ratis
- Raft
- leader election
- leader change
- follower lag
- slow follower
- log append latency
- fsync
- failover
- pipeline slow
x-ozone-groups:
  primary:
  - ratis_server
  - ratis_leader
  - ratis_log
  secondary:
  - ratis_state
  - ratis_grpc
  - ratis_client
x-ozone-not:
- term: charting Ratis metrics without component
  why: OM, SCM and DataNode export identical names
  instead: filter component="om", "scm" or "datanode"
- term: latency in nanoseconds
  why: Ratis timers are exported in seconds
  instead: unit s (follower rpc_response_time and election elapsed times are ms)
- term: averaging quantile series across nodes
  why: quantiles cannot be averaged
  instead: max by (instance) with the quantile label
- term: follower metrics read on followers
  why: ratis_log_appender_follower_* and ratis_grpc_* exist on the leader only
  instead: select all instances, expect series from the leader
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Did a leader election or failover happen in OM, SCM or a DataNode pipeline
* Which follower lags behind the leader
* Raft log append, flush and sync latency per node (slow disk)
* Raft write latency and failed writes seen by the Raft server

# Key metrics
Quantile series carry a `quantile` label (0.5 to 0.99). DataNodes run one Raft group per pipeline; the series are per instance.

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Elections | `ratis_leader_election_electionCount`, `_timeoutCount` | [Ratis leader election](../metrics/ratis_leader.md) | `increase()` per instance |
| Leader contact age | `ratis_leader_election_lastLeaderElapsedTime` (ms) | same | `max by (instance)` |
| Election duration | `ratis_leader_election_electionTime{quantile="0.99"}` (s) | same | per instance |
| Follower replicated index | `ratis_log_appender_follower_match_index` (label `follower`) | [Ratis log write path](../metrics/ratis_log.md) | gauge; leader reports; a value that stops growing while others grow = lagging follower |
| Follower silence | `ratis_log_appender_follower_rpc_response_time` (ms) | same | gauge, leader only |
| Log append latency | `ratis_log_worker_appendEntryLatency{quantile="0.99"}` (s) | same | `max by (instance)` |
| Sync (fsync) latency | `ratis_log_worker_syncTime{quantile="0.99"}` (s) | same | `max by (instance)` |
| Appends per second | `ratis_log_worker_appendEntryCount` | same | `rate()` |
| Raft write latency, rate | `ratis_server_clientWriteRequest{quantile="0.99"}`, `_count` | [Ratis server requests](../metrics/ratis_server.md) | p99 per instance; `rate()` |
| Failed writes, queue | `ratis_server_numFailedClientWriteOnServer`, `_numPendingRequestInQueue` | same | `increase()`; gauge |
| Apply backlog | `ratis_state_machine_appliedIndex` minus `_applyCompletedIndex` | [Ratis state machine](../metrics/ratis_state.md) | gauge difference |
| AppendEntries to followers | `ratis_grpc_log_appender_num_retries`, `_<peer>_latency` (s) | [Ratis gRPC log appender](../metrics/ratis_grpc.md) | `increase()`; regex name |
| Ratis client calls | `ratis_client_message_metrics_*` | [Ratis client](../metrics/ratis_client.md) | regex; no series on an idle cluster |

# Panels to build
* Elections and timeouts per component; follower match index and silence (leader only).
* Append and sync p99 per node; Raft write rate and p99.

# Examples
* OM elections in the last hour
```promql
max by (instance) (increase(ratis_leader_election_electionCount{component="om"}[1h]))
```
* SCM time since last leader contact (ms)
```promql
max by (instance) (ratis_leader_election_lastLeaderElapsedTime{component="scm"})
```
* OM follower match index (leader reports)
```promql
max by (instance, follower) (ratis_log_appender_follower_match_index{component="om"})
```
* OM log append p99 (s)
```promql
max by (instance) (ratis_log_worker_appendEntryLatency{component="om",quantile="0.99"})
```
* DataNode Raft fsync p99 (s)
```promql
max by (instance) (ratis_log_worker_syncTime{component="datanode",quantile="0.99"})
```
* DataNode Raft appends per second
```promql
sum by (instance) (rate(ratis_log_worker_appendEntryCount{component="datanode"}[1m]))
```

# Watch out
* No elections on an idle cluster is normal.
* `electionCount` counts elections a server completed; it does not name the leader.
* Never `rate()` index gauges (`match_index`, `appliedIndex`).

# See also
* [Ratis server requests](../metrics/ratis_server.md) - client request timers
* [Ratis gRPC log appender](../metrics/ratis_grpc.md) - leader to follower latency
* [OM HA metrics](../metrics/omha_metrics.md) - OM leader view
