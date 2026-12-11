---
type: Ozone Metric Group
title: Ratis log write path
description: Raft log append, flush, sync and cache metrics plus leader-side follower replication progress, reported by OM, SCM and DataNode Ratis groups.
tags:
- ratis
- raft-log
- latency
- fsync
- replication
x-ozone-group: ratis_log
x-ozone-services:
- datanode
- om
- scm
x-ozone-prefixes:
- ratis_log_appender_
- ratis_log_worker_
x-ozone-aliases:
- Raft log
- log append latency
- ratis log append
- fsync latency
- log flush
- sync time
- follower lag
- replication lag
- follower match index
- segment
- log cache
- purge log
- Raft log queue
- HA write slow
x-ozone-metrics: 40
x-ozone-review:
  reviewed: 40
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: average the latency quantiles across nodes
  why: quantile series exist per node and cannot be averaged
  instead: chart per instance, or max by (instance)
- term: rate() on follower match_index or next_index
  why: they are gauges (log indexes)
  instead: plot as is; leader log index minus match index is the lag
- term: chart follower metrics on followers
  why: only the leader reports ratis_log_appender_follower_*
  instead: select all instances and expect series from the leader only
- term: the timers as nanoseconds
  why: exported in seconds
  instead: unit s
x-ozone-prefer:
- For the AppendEntries RPC latency between leader and follower use ratis_grpc.
- For the apply side of the state machine use ratis_state.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

The ratis_log_worker_* metrics come from RaftLogMetrics (SegmentedRaftLogWorker and the log cache in Ratis 3.3.1) and are reported by every service that runs Raft: OM, SCM and DataNodes. They cover the time to append, flush and sync entries, the worker queues, log segment sizes, cache hits, and the number of committed entries by type. The ratis_log_appender_follower_* gauges are leader-only: they give, per follower (label `follower`), the match index, next index and milliseconds since the last RPC response. Timers are exported in seconds; each timer has a _count series. Chart one service at a time with the `component` label.

# Use for
* Raft log append and fsync latency per node (slow disk on OM, SCM or DataNode)
* Log entries appended and flushed per second
* Follower replication progress and how silent a follower is
* Log worker queue depth and segment size
* Log state machine data read/write timeouts

# Watch out
* Not: average the latency quantiles across nodes. Why: quantile series exist per node and cannot be averaged. Instead: chart per instance, or max by (instance).
* Not: rate() on follower match_index or next_index. Why: they are gauges (log indexes). Instead: plot as is; leader log index minus match index is the lag.
* Not: chart follower metrics on followers. Why: only the leader reports ratis_log_appender_follower_*. Instead: select all instances and expect series from the leader only.
* Not: the timers as nanoseconds. Why: exported in seconds. Instead: unit s.
* Prefer: For the AppendEntries RPC latency between leader and follower use ratis_grpc.
* Prefer: For the apply side of the state machine use ratis_state.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_log_appender_follower_match_index` | gauge | count | - | Per follower peer id (exported as the Prometheus label follower, not part of the name): highest log index known to be replicated on that follower, read by a gauge at scrape time. Only meaningful on the leader. | Gauge: plot as is. Leader log index minus this value is the replication lag. Do not rate() it. | reviewed | LogAppenderMetrics.java:50 |
| `ratis_log_appender_follower_next_index` | gauge | count | - | Per follower peer id (exported as the Prometheus label follower, not part of the name): next log index the leader will send to that follower, read by a gauge at scrape time. | Gauge: plot as is on the leader. Do not rate() it. | reviewed | LogAppenderMetrics.java:49 |
| `ratis_log_appender_follower_rpc_response_time` | gauge | ms | - | Per follower peer id (exported as the Prometheus label follower, not part of the name): milliseconds since the last RPC response from that follower (elapsedTimeMs of the last RPC timestamp), read at scrape time. | Gauge: plot as is per follower on the leader; a growing value means the follower is silent. Do not rate() it. | reviewed | LogAppenderMetrics.java:51 |
| `ratis_log_worker_appendEntryCount` | counter | count | - | Number of entries appended to the Raft log, incremented in onRaftLogAppendEntry. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_appendEntryLatency` | quantiles | s | - | Total time to append one Raft log entry. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds. | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_appendEntryLatency_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_appendEntryLatency timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_cacheHitCount` | counter | count | - | Number of Raft log cache hits. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_cacheMissCount` | counter | count | - | Number of Raft log cache misses. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_closedSegmentsNum` | gauge | count | - | Number of closed segments held in the Raft log cache, read at scrape time. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_closedSegmentsSizeInBytes` | gauge | bytes | - | Total size of closed segments in the Raft log cache, read at scrape time. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_configLogEntryCount` | counter | count | - | Number of committed configuration log entries, incremented in onLogEntryCommitted by entry type. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | RaftLogMetricsBase.java |
| `ratis_log_worker_dataQueueSize` | gauge | count | - | Number of Raft log operations currently in the data queue. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_enqueuedTime` | quantiles | s | - | Time a Raft log operation spent in the queue. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_enqueuedTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_enqueuedTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_finalizelogsegmentExecutionTime` | quantiles | s | - | Execution time of the Raft log finalize-log-segment task (name built at run time from the lowercased task class name). Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java:145-148 |
| `ratis_log_worker_finalizelogsegmentExecutionTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_finalizelogsegmentExecutionTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java:145-148 |
| `ratis_log_worker_flushCount` | counter | count | - | Number of times the Raft log was flushed (onRaftLogFlush). | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_flushTime` | quantiles | s | - | Time to flush the Raft log. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_flushTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_flushTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_metadataLogEntryCount` | counter | count | - | Number of committed metadata log entries, incremented in onLogEntryCommitted by entry type. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | RaftLogMetricsBase.java |
| `ratis_log_worker_numStateMachineDataReadTimeout` | counter | count | - | Number of state machine data read timeouts. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_numStateMachineDataWriteTimeout` | counter | count | - | Number of state machine data write timeouts. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_openSegmentSizeInBytes` | gauge | bytes | - | Size of the open segment in the Raft log cache. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_purgeLog` | quantiles | s | - | Time to purge old Raft log segments. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds. | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_purgeLog_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_purgeLog timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_queueingDelay` | quantiles | s | - | Time a Raft log operation waited to get into the queue because it was full. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_queueingDelay_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_queueingDelay timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_readEntryLatency` | quantiles | s | - | Time to read an entry from the Raft log file and build the log entry. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_readEntryLatency_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_readEntryLatency timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_segmentLoadLatency` | quantiles | s | - | Time to load and process Raft log segments at restart. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_segmentLoadLatency_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_segmentLoadLatency timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_startlogsegmentExecutionTime` | quantiles | s | - | Execution time of the Raft log start-log-segment task (name built at run time from the lowercased task class name). Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java:145-148 |
| `ratis_log_worker_startlogsegmentExecutionTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_startlogsegmentExecutionTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java:145-148 |
| `ratis_log_worker_stateMachineLogEntryCount` | counter | count | - | Number of committed state machine log entries (the normal client write entries), incremented in onLogEntryCommitted by entry type. | Counter in Ratis code (only incremented). Prometheus reports it as a gauge. Use rate() or increase() per node; sum() across nodes. | reviewed | RaftLogMetricsBase.java |
| `ratis_log_worker_syncBatchSize` | gauge | count | - | Number of Raft log entries synced in the latest flush call. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_syncTime` | quantiles | s | - | Time to sync (fsync) the Raft log. Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_syncTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_syncTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_workerQueueSize` | gauge | count | - | Number of committed entries waiting to be synced by the log worker. | Gauge: plot as is per node, or max/avg across nodes. Do not rate(). | reviewed | SegmentedRaftLogMetrics.java |
| `ratis_log_worker_writelogExecutionTime` | quantiles | s | - | Execution time of the Raft log write-log task (name built at run time from the lowercased task class name). Timer; the summary series carry quantiles of the sampled duration. Values are exported in seconds (Dropwizard nanoseconds scaled by 1e-9). | Summary from a Dropwizard timer, quantile values in seconds. Plot the quantile series per node only; never average quantiles across nodes. Use rate() of the _count series for the sample rate. | reviewed | SegmentedRaftLogMetrics.java:145-148 |
| `ratis_log_worker_writelogExecutionTime_count` | counter | count | - | Number of samples recorded by the ratis_log_worker_writelogExecutionTime timer. | Count of samples in the timer, increasing since start. Use rate() or increase(). | reviewed | SegmentedRaftLogMetrics.java:145-148 |

# Examples

* OM Raft log entries appended per second (unit `ops`)

```promql
sum by (instance) (rate(ratis_log_worker_appendEntryCount{component="om"}[1m]))
```

* OM log append latency p99 per node (unit `s`)

```promql
max by (instance) (ratis_log_worker_appendEntryLatency{component="om",quantile="0.99"})
```

* DataNode Raft log sync (fsync) p99 per node (unit `s`)

```promql
max by (instance) (ratis_log_worker_syncTime{component="datanode",quantile="0.99"})
```

* OM follower match index on the leader (unit `short`)

```promql
max by (instance, follower) (ratis_log_appender_follower_match_index{component="om"})
```

# See also
* [Ratis server requests](ratis_server.md) - related group
* [Ratis gRPC log appender](ratis_grpc.md) - related group
* [Ratis state machine apply](ratis_state.md) - related group
* [DataNode Ratis pipelines](../topics/datanode-ratis-pipelines.md) - topic
* [OM HA, leader and Ratis health](../topics/om-ha-ratis.md) - topic
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
