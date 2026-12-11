---
type: Ozone Metric Group
title: Ratis leader election
description: Leader election counts, timeouts, election time, leadership transfers and time since the last leader heartbeat, for OM, SCM and DataNode Raft groups.
tags:
- ratis
- leader-election
- raft
- ha
- failover
x-ozone-group: ratis_leader
x-ozone-services:
- datanode
- om
- scm
x-ozone-prefixes:
- ratis_leader_election_
x-ozone-aliases:
- leader election
- Raft election
- leader change
- failover
- election timeout
- leadership transfer
- OM failover
- SCM failover
- no leader
- time since last leader
- election count
x-ozone-metrics: 7
x-ozone-review:
  reviewed: 7
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() or sum of electionCount to find the current leader
  why: the counter only says how many elections this server completed
  instead: use increase() per instance for changes; use the follower metrics in ratis_log for the leader
- term: lastLeaderElectionElapsedTime of -1 as an error
  why: -1 means no election since start
  instead: ignore -1
- term: electionTime quantiles averaged across nodes
  why: quantiles cannot be averaged
  instead: chart per instance
x-ozone-prefer:
- For the heartbeat age per follower on the leader use ratis_server.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

LeaderElectionMetrics in the Ratis server (Ratis 3.3.1) is reported by every service that runs Raft: OM, SCM and DataNodes (one Raft group per pipeline, label `group`). It counts elections, election timeouts and leadership transfers handled by this server, times each election, and exposes the milliseconds since this server last heard from the leader and since it last completed an election. The counters are monotonic although Prometheus types them as gauges. The electionTime timer is exported in seconds.

# Use for
* Leader changes in a time range for OM, SCM or a DataNode pipeline
* Election timeouts that indicate a silent leader or network trouble
* How long a follower has gone without hearing from the leader
* Election duration

# Watch out
* Not: rate() or sum of electionCount to find the current leader. Why: the counter only says how many elections this server completed. Instead: use increase() per instance for changes; use the follower metrics in ratis_log for the leader.
* Not: lastLeaderElectionElapsedTime of -1 as an error. Why: -1 means no election since start. Instead: ignore -1.
* Not: electionTime quantiles averaged across nodes. Why: quantiles cannot be averaged. Instead: chart per instance.
* Prefer: For the heartbeat age per follower on the leader use ratis_server.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_leader_election_electionCount` | counter | count | - | Number of leader elections this server has completed (Ratis counter exposed as a gauge). | Monotonic: use increase(); alert on increases outside planned restarts. | reviewed | LeaderElectionMetrics.java:77 |
| `ratis_leader_election_electionTime` | quantiles | s | - | Time taken by leader elections on this server, as a summary (quantiles). Exported in seconds (the Prometheus Dropwizard exporter converts timer values). | Per node only; never average quantiles across nodes. | reviewed | LeaderElectionMetrics.java:52 |
| `ratis_leader_election_electionTime_count` | counter | ops | - | Number of leader elections timed in the electionTime summary. | increase() per node. | reviewed | LeaderElectionMetrics.java:52 |
| `ratis_leader_election_lastLeaderElapsedTime` | gauge | ms | - | Milliseconds since this server last heard from the current leader (supplied by the Raft server state). | Plot as is per node; it grows toward the election timeout when the leader is silent. | reviewed | LeaderElectionMetrics.java:60 |
| `ratis_leader_election_lastLeaderElectionElapsedTime` | gauge | ms | - | Milliseconds since this server last completed a leader election; -1 if none has happened since start. | Plot as is per node; ignore -1. | reviewed | LeaderElectionMetrics.java:61 |
| `ratis_leader_election_timeoutCount` | counter | count | - | Number of leader election timeouts on this server (Ratis counter exposed as a gauge). | Monotonic: use increase(). | reviewed | LeaderElectionMetrics.java:86 |
| `ratis_leader_election_transferLeadershipCount` | counter | count | - | Number of leadership transfers handled by this server (Ratis counter exposed as a gauge). | Monotonic: use increase(). | reviewed | LeaderElectionMetrics.java:90 |

# Examples

* OM elections in the last hour (unit `short`)

```promql
max by (instance) (increase(ratis_leader_election_electionCount{component="om"}[1h]))
```

* OM election timeouts in the last hour (unit `short`)

```promql
max by (instance) (increase(ratis_leader_election_timeoutCount{component="om"}[1h]))
```

* OM time since last leader contact (unit `ms`)

```promql
max by (instance) (ratis_leader_election_lastLeaderElapsedTime{component="om"})
```

# See also
* [Ratis server requests](ratis_server.md) - related group
* [Ratis gRPC log appender](ratis_grpc.md) - related group
* [Ratis state machine apply](ratis_state.md) - related group
* [DataNode Ratis pipelines](../topics/datanode-ratis-pipelines.md) - topic
* [OM HA, leader and Ratis health](../topics/om-ha-ratis.md) - topic
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
