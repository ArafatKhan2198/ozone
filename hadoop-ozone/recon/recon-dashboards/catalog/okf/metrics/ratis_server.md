---
type: Ozone Metric Group
title: Ratis server requests
description: Raft server view of client requests on OM, SCM and DataNode Ratis groups - request timers, failures, queue and resource limits, retry cache, peer commit index, heartbeat age and gRPC message counts.
tags:
- ratis
- raft
- requests
- retry-cache
- latency
x-ozone-group: ratis_server
x-ozone-services:
- datanode
- om
- scm
x-ozone-prefixes:
- ratis_server_clientWatch_
- ratis_server_message_
- ratis_server_numWatch_
x-ozone-aliases:
- Raft
- Ratis server
- client write latency
- Raft write request
- retry cache
- commit index
- peer commit index
- request queue limit
- throttling
- watch request
- follower heartbeat
- stale read
- OM HA write path
- install snapshot
x-ozone-metrics: 74
x-ozone-review:
  reviewed: 72
  low_confidence: 2
  unresolved: 4
  never_update: 0
x-ozone-not:
- term: chart OM, SCM and DataNode Ratis metrics together
  why: all three services export the same metric names
  instead: filter by the component label, for example component="om"
- term: chart ratis_server_<peer>_lastHeartbeatElapsedTime on followers
  why: it is recorded on the leader only
  instead: look at the leader and use max across the series
- term: read the timer series as nanoseconds
  why: the Prometheus exporter converts them to seconds
  instead: use unit s
- term: numRequestsByteSizeLimitHits as the combined resource limit
  why: it counts byte-size limit hits; numResourceLimitHits is the combined one
  instead: use each name as its own counter
x-ozone-prefer:
- For the Raft log write path (append, flush, sync) use ratis_log.
- For leader-to-follower AppendEntries latency use ratis_grpc.
- For elections and leader changes use ratis_leader.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

RaftServerMetricsImpl in the Ratis server (Ratis 3.3.1) is reported by every service that runs a Raft group: OM, SCM and DataNodes (one Raft group per pipeline, told apart by the `group` label). It holds a timer per client request type (Read, StaleRead, Watch, Write), counters for failed requests and for queue and resource limit hits, gauges for the pending request queue and the retry cache, the commit index known for each peer, and per-peer heartbeat age on the leader. The ratis_server_message_metrics_* counters count the Raft gRPC calls (appendEntries, requestVote, installSnapshot, client ordered/unordered, groupManagement) started and completed on this server; the peer id is part of the name. Timers are exported in seconds.

# Use for
* OM, SCM or DataNode Raft write request rate and latency
* Retry cache entries, hits and misses
* Client throttling: queue and byte-size limit hits, pending requests
* Commit index per peer and how long since the leader last heard from a follower
* Failed Raft client requests per node

# Watch out
* Not: chart OM, SCM and DataNode Ratis metrics together. Why: all three services export the same metric names. Instead: filter by the component label, for example component="om".
* Not: chart ratis_server_<peer>_lastHeartbeatElapsedTime on followers. Why: it is recorded on the leader only. Instead: look at the leader and use max across the series.
* Not: read the timer series as nanoseconds. Why: the Prometheus exporter converts them to seconds. Instead: use unit s.
* Not: numRequestsByteSizeLimitHits as the combined resource limit. Why: it counts byte-size limit hits; numResourceLimitHits is the combined one. Instead: use each name as its own counter.
* Prefer: For the Raft log write path (append, flush, sync) use ratis_log.
* Prefer: For leader-to-follower AppendEntries latency use ratis_grpc.
* Prefer: For elections and leader changes use ratis_leader.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_server_<uuid>_lastHeartbeatElapsedTime` | gauge | ns | - | On the leader, time since the last heartbeat or append response from the follower in the name (<uuid>, om1, om2 are follower peer ids). Recorded in nanoseconds per the code. Only present on the leader. | Plot per follower on the leader; alert on large or growing values. Use max across series; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientReadRequest` | quantiles | s | - | Timer of client Read requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientReadRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientReadRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientStaleReadRequest` | quantiles | s | - | Timer of client StaleRead requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientStaleReadRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientStaleReadRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatchRequest` | quantiles | s | - | Timer of client Watch requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatchRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWatchRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_ALLRequest` | quantiles | s | - | Timer of client Watch_ALL requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_ALLRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWatch_ALLRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_ALL_COMMITTEDRequest` | quantiles | s | - | Timer of client Watch_ALL_COMMITTED requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_ALL_COMMITTEDRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWatch_ALL_COMMITTEDRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_MAJORITY_COMMITTEDRequest` | quantiles | s | - | Timer of client Watch_MAJORITY_COMMITTED requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_MAJORITY_COMMITTEDRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWatch_MAJORITY_COMMITTEDRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_UNRECOGNIZEDRequest` | quantiles | s | - | Timer of client Watch_UNRECOGNIZED requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWatch_UNRECOGNIZEDRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWatch_UNRECOGNIZEDRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWriteRequest` | quantiles | s | - | Timer of client Write requests handled by the Raft server; Prometheus summary with quantiles and a count series. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_clientWriteRequest_count` | counter | count | - | Number of samples recorded by the timer ratis_server_clientWriteRequest since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_follower_entry_latency` | quantiles | s | - | Timer of follower appendEntries handling for requests that carry log entries. The code name is follower_append_entry_latency; the exposed name lacks 'append', which the code read does not explain. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | unresolved | RaftServerMetricsImpl.java |
| `ratis_server_follower_entry_latency_count` | counter | count | - | Number of samples recorded by the timer ratis_server_follower_entry_latency since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_follower_entry_latency_heartbeat` | quantiles | s | - | Timer of follower appendEntries handling for heartbeat (empty) requests. The code name is follower_append_entry_latency; the exposed name lacks 'append', which the code read does not explain. | Per node only. Quantile series of a Dropwizard timer over its sliding window; values are seconds (the Dropwizard exporter converts timer nanoseconds to seconds; confirmed live). Never average quantiles across nodes; do not rate(). | unresolved | RaftServerMetricsImpl.java |
| `ratis_server_follower_entry_latency_heartbeat_count` | counter | count | - | Number of samples recorded by the timer ratis_server_follower_entry_latency_heartbeat since start (the count series of that summary). | rate() or increase() per node; sum across nodes. Use with the quantiles of the same timer. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_AdminProtocolService_groupManagement_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_<uuid>_ratis_grpc_AdminProtocolService_groupManagement_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_AdminProtocolService_groupManagement_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_ordered_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_ordered_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_ordered_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_unordered_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_unordered_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftClientProtocolService_unordered_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_appendEntries_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_installSnapshot_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_installSnapshot_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_installSnapshot_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_requestVote_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_requestVote_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_<uuid>_ratis_grpc_RaftServerProtocolService_requestVote_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om1_ratis_grpc_RaftServerProtocolService_appendEntries_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om1_ratis_grpc_RaftServerProtocolService_requestVote_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_om1_ratis_grpc_RaftServerProtocolService_requestVote_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om1_ratis_grpc_RaftServerProtocolService_requestVote_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om2_ratis_grpc_RaftServerProtocolService_appendEntries_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om2_ratis_grpc_RaftServerProtocolService_requestVote_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_om2_ratis_grpc_RaftServerProtocolService_requestVote_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om2_ratis_grpc_RaftServerProtocolService_requestVote_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om3_ratis_grpc_RaftServerProtocolService_requestVote_OK_completed_total` | counter | ops | - | Count of gRPC calls started and completed with status OK for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. Part of `ratis_server_message_metrics_om3_ratis_grpc_RaftServerProtocolService_requestVote_started_total`. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_message_metrics_om3_ratis_grpc_RaftServerProtocolService_requestVote_started_total` | counter | ops | - | Count of gRPC calls started for the service and method in the name. The <uuid> or omN part is the Ratis peer id of this server. Name is built at run time as method prefix + _started_total or _completed_total. | rate() or increase() per node. Compare started with OK_completed to see failed or in-flight calls. | reviewed | MessageMetrics.java |
| `ratis_server_numFailedClientReadOnServer` | counter | count | - | Number of client Read requests that failed on this server. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numFailedClientStaleReadOnServer` | counter | count | - | Number of client StaleRead requests that failed on this server. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numFailedClientStreamOnServer` | counter | count | - | Number of client Stream requests that failed on this server. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numFailedClientWatchOnServer` | counter | count | - | Number of client Watch requests that failed on this server. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numFailedClientWriteOnServer` | counter | count | - | Number of client Write requests that failed on this server. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numInstallSnapshot` | counter | count | - | Number of snapshots installed on this server (incremented in onSnapshotInstalled). | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numPendingRequestInQueue` | gauge | count | - | Current number of client requests pending in the server request queue. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numPendingRequestMegaByteSize` | gauge | other | - | Current size of the pending client requests, in megabytes (not bytes). | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numRequestQueueLimitHits` | counter | count | - | Number of times the request queue limit was hit and a request was rejected. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numRequestsByteSizeLimitHits` | counter | count | - | Number of times the request byte-size limit was hit and a request was rejected (onRequestByteSizeLimitHit). | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numResourceLimitHits` | counter | count | - | Number of times the request byte-size limit was hit and a request was rejected (onRequestByteSizeLimitHit). | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatchRequestInQueue` | gauge | count | - | Current number of watch requests waiting in the watch queue. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatchRequestQueueLimitHits` | counter | count | - | Number of times the watch queue limit was hit and a request was rejected. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatchRequestTimeout` | counter | count | - | Number of watch requests that timed out. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALLRequestInQueue` | gauge | count | - | Current number of watch requests waiting in the watch queue. Replication level is in the name. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALLRequestQueueLimitHits` | counter | count | - | Number of times the watch queue limit was hit and a request was rejected. The replication level (ALL, ALL_COMMITTED, MAJORITY_COMMITTED, UNRECOGNIZED) is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALLRequestTimeout` | counter | count | - | Number of watch requests that timed out. Replication level is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALL_COMMITTEDRequestInQueue` | gauge | count | - | Current number of watch requests waiting in the watch queue. Replication level is in the name. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALL_COMMITTEDRequestQueueLimitHits` | counter | count | - | Number of times the watch queue limit was hit and a request was rejected. The replication level (ALL, ALL_COMMITTED, MAJORITY_COMMITTED, UNRECOGNIZED) is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_ALL_COMMITTEDRequestTimeout` | counter | count | - | Number of watch requests that timed out. Replication level is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_MAJORITY_COMMITTEDRequestInQueue` | gauge | count | - | Current number of watch requests waiting in the watch queue. Replication level is in the name. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_MAJORITY_COMMITTEDRequestQueueLimitHits` | counter | count | - | Number of times the watch queue limit was hit and a request was rejected. The replication level (ALL, ALL_COMMITTED, MAJORITY_COMMITTED, UNRECOGNIZED) is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_MAJORITY_COMMITTEDRequestTimeout` | counter | count | - | Number of watch requests that timed out. Replication level is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_UNRECOGNIZEDRequestInQueue` | gauge | count | - | Current number of watch requests waiting in the watch queue. Replication level is in the name. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_UNRECOGNIZEDRequestQueueLimitHits` | counter | count | - | Number of times the watch queue limit was hit and a request was rejected. The replication level (ALL, ALL_COMMITTED, MAJORITY_COMMITTED, UNRECOGNIZED) is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. Any increase means clients are being throttled. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_numWatch_UNRECOGNIZEDRequestTimeout` | counter | count | - | Number of watch requests that timed out. Replication level is in the name. | Cumulative count since the Ratis server started, exposed as a gauge but it only increases. Use rate() or increase() per node; sum across nodes if needed. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_om1_lastHeartbeatElapsedTime` | gauge | ns | - | On the leader, time since the last heartbeat or append response from the follower in the name (<uuid>, om1, om2 are follower peer ids). Recorded in nanoseconds per the code. Only present on the leader. | Plot per follower on the leader; alert on large or growing values. Use max across series; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_om2_lastHeartbeatElapsedTime` | gauge | ns | - | On the leader, time since the last heartbeat or append response from the follower in the name (<uuid>, om1, om2 are follower peer ids). Recorded in nanoseconds per the code. Only present on the leader. | Plot per follower on the leader; alert on large or growing values. Use max across series; do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_peerCommitIndex` | gauge | count | - | Raft commit index this server knows for a peer (one gauge per peer id). Grows as log entries commit. | Plot per peer; the gap between peers shows replication lag. Do not sum across peers. | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_retryCacheEntryCount` | gauge | count | - | Number of entries in the retry cache. Read from the retry cache statistics at scrape time. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_retryCacheHitCount` | gauge | count | - | Retry cache hits since start. Read from the retry cache statistics at scrape time. | Value only grows: use rate() or increase() per node. | unresolved | RaftServerMetricsImpl.java |
| `ratis_server_retryCacheHitRate` | gauge | ratio | - | Retry cache hit rate. Read from the retry cache statistics at scrape time. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |
| `ratis_server_retryCacheMissCount` | gauge | count | - | Retry cache misses since start. Read from the retry cache statistics at scrape time. | Value only grows: use rate() or increase() per node. | unresolved | RaftServerMetricsImpl.java |
| `ratis_server_retryCacheMissRate` | gauge | ratio | - | Retry cache miss rate. Read from the retry cache statistics at scrape time. | Plot as is per node; use max or avg across nodes. Do not rate(). | reviewed | RaftServerMetricsImpl.java |

# Examples

* OM Raft write requests per second (unit `ops`)

```promql
sum by (instance) (rate(ratis_server_clientWriteRequest_count{component="om"}[1m]))
```

* OM Raft write latency p99 per node (unit `s`)

```promql
max by (instance) (ratis_server_clientWriteRequest{component="om",quantile="0.99"})
```

* OM retry cache hits in 5 minutes (unit `short`)

```promql
max by (instance) (increase(ratis_server_retryCacheHitCount{component="om"}[5m]))
```

* OM pending client requests in the queue (unit `short`)

```promql
max by (instance) (ratis_server_numPendingRequestInQueue{component="om"})
```

# See also
* [Ratis log write path](ratis_log.md) - related group
* [Ratis gRPC log appender](ratis_grpc.md) - related group
* [Ratis leader election](ratis_leader.md) - related group
* [Ratis state machine apply](ratis_state.md) - related group
* [DataNode Ratis pipelines](../topics/datanode-ratis-pipelines.md) - topic
* [OM HA, leader and Ratis health](../topics/om-ha-ratis.md) - topic
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
* [SCM pipelines](../topics/scm-pipelines.md) - topic
