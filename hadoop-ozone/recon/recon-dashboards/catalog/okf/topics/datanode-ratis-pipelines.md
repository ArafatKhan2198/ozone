---
type: Ozone Monitoring Topic
title: DataNode Ratis pipelines
description: Raft health of the Ratis pipelines on DataNodes - log append and sync latency, leader and followers, heartbeats, elections, apply lag; use component="datanode". Reported by each DataNode.
tags:
- datanode
- ratis
- pipeline
- raft
- latency
x-ozone-aliases:
- ratis
- raft
- pipeline
- log append
- fsync
- leader
- follower
- heartbeat
- election
- replication lag
- slow pipeline
- flapping leader
x-ozone-groups:
  primary:
  - ratis_server
  - ratis_log
  secondary:
  - ratis_grpc
  - ratis_leader
  - ratis_state
  - csm_metrics
x-ozone-not:
- term: Ratis metrics without component="datanode"
  why: OM, SCM and DataNodes export the same metric names
  instead: always add {component="datanode"}
- term: sum or avg of quantile series across nodes or pipelines
  why: percentiles cannot be combined
  instead: max by (instance, group) with quantile="0.99"
- term: follower metrics and lastHeartbeatElapsedTime on followers
  why: only the pipeline leader reports ratis_log_appender_follower_*, ratis_grpc_log_appender_* and heartbeat age
  instead: expect series on the leader only; the leader of a group is the instance that has them
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* Is the Raft log append, flush or sync slow on any DataNode pipeline?
* Which DataNode is the leader of each pipeline, and are its followers keeping up?
* Are heartbeats to followers late?
* Are leader elections or timeouts happening (flapping)?
* How far behind is the state machine apply versus the commit index?

# Key metrics
Series carry `group` (the pipeline) and `instance` (the DataNode).

| You want | Metric | Group | How to chart |
|---|---|---|---|
| Log entries appended per second | `ratis_log_worker_appendEntryCount` | [Ratis log write path](../metrics/ratis_log.md) | `sum by (instance) (rate(...[1m]))` |
| Append, flush and sync latency | `ratis_log_worker_appendEntryLatency`, `ratis_log_worker_flushTime`, `ratis_log_worker_syncTime` | [Ratis log write path](../metrics/ratis_log.md) | `max by (instance, group) (...{quantile="0.99"})`, `s` |
| Follower progress (leader only) | `ratis_log_appender_follower_match_index`, `ratis_log_appender_follower_rpc_response_time` | [Ratis log write path](../metrics/ratis_log.md) | by `follower` label; `ms` |
| Heartbeat age per follower (leader only) | `ratis_server_<uuid>_lastHeartbeatElapsedTime` | [Ratis server requests](../metrics/ratis_server.md) | name regex, see example; `ns` |
| Commit index per peer | `ratis_server_peerCommitIndex` | [Ratis server requests](../metrics/ratis_server.md) | as is; gap between peers is lag |
| Heartbeat and AppendEntries latency (leader) | `ratis_grpc_log_appender_<peer>_latency_heartbeat`, `ratis_grpc_log_appender_<peer>_latency` | [Ratis gRPC log appender](../metrics/ratis_grpc.md) | name regex, `quantile="0.99"`, `s` |
| Elections and timeouts | `ratis_leader_election_electionCount`, `ratis_leader_election_timeoutCount` | [Ratis leader election](../metrics/ratis_leader.md) | `increase(...[1h])` |
| Applied versus completed index | `ratis_state_machine_appliedIndex`, `ratis_state_machine_applyCompletedIndex` | [Ratis state machine apply](../metrics/ratis_state.md) | as is per pipeline |
| Apply backlog | `csm_metrics_pending_apply_transactions` | [DataNode Ratis state machine](../metrics/csm_metrics.md) | `max by (instance)`; `increase` |

# Panels to build
* Append, flush and sync p99 per pipeline (`s`); pipelines led per DataNode (stat).
* Follower match index and heartbeat age on the leader; elections per hour (`short`).

# Examples
* Append latency p99 per pipeline, `s`
```promql
max by (instance, group) (ratis_log_worker_appendEntryLatency{component="datanode",quantile="0.99"})
```
* Raft log sync (fsync) p99, `s`
```promql
max by (instance, group) (ratis_log_worker_syncTime{component="datanode",quantile="0.99"})
```
* Pipelines led by each DataNode (follower series exist on the leader only)
```promql
count by (instance, group) (ratis_log_appender_follower_match_index{component="datanode"})
```
* Heartbeat age per follower, `ns`
```promql
max by (instance, group) ({__name__=~"ratis_server_.*_lastHeartbeatElapsedTime",component="datanode"})
```
* Heartbeat latency p99 to followers, `s`
```promql
max by (instance, group) ({__name__=~"ratis_grpc_log_appender_.*_latency_heartbeat",component="datanode",quantile="0.99"})
```

# Watch out
* Ratis timers and quantiles are in seconds, not nanoseconds; `lastHeartbeatElapsedTime` is `ns`, `rpc_response_time` is `ms`.
* `<uuid>` and `<peer>` in names are follower ids; use a name regex as in the examples.
* An idle pipeline has flat counters; that is normal.

# See also
* [DataNode write path](datanode-write-path.md) - WriteChunk and PutBlock on top of these pipelines
* [OM HA and Ratis](om-ha-ratis.md) - the same Ratis metrics on the OM (`component="om"`)
