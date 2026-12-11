---
type: Ozone Metric Group
title: Ratis client message counters
description: Per-client counters of Raft gRPC calls started by a Ratis client, for example groupManagement; reported by any service that embeds a Ratis client.
tags:
- ratis
- client
- grpc
- raft
x-ozone-group: ratis_client
x-ozone-services:
- datanode
x-ozone-prefixes:
- ratis_client_message_
x-ozone-aliases:
- Ratis client
- client message metrics
- groupManagement
- Raft client RPC
- AdminProtocolService
- RaftClient
- group management
- Ratis client calls
x-ozone-metrics: 1
x-ozone-review:
  reviewed: 1
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: a fixed metric name in a dashboard
  why: the client id and group uuid are part of the name and change on restart
  instead: select with a name regex
x-ozone-prefer:
- For server-side counts of the same Raft gRPC calls use ratis_server (ratis_server_message_metrics_*).
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Overview

MessageMetrics in ratis-grpc counts RPCs started by a Ratis client. The metric name is built at run time from the client id, the group uuid, the gRPC service and the method, so each client instance and group creates its own series. The only entry in the catalog is the AdminProtocolService groupManagement started counter. It counts RPC starts, not completions.

# Use for
* Group management calls issued by a Ratis client

# Watch out
* Not: a fixed metric name in a dashboard. Why: the client id and group uuid are part of the name and change on restart. Instead: select with a name regex.
* Prefer: For server-side counts of the same Raft gRPC calls use ratis_server (ratis_server_message_metrics_*).

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ratis_client_message_metrics_client_EBC196A0CA2B__<uuid>_ratis_grpc_AdminProtocolService_groupManagement_started_total` | counter | ops | - | Ratis client message counter: number of AdminProtocolService.groupManagement RPCs started by a Ratis client (client id and group are in the name, the uuid is the group/client instance). Counts RPC starts, not completions. | rate() or increase(). Instance name varies per client and group, so aggregate with a regex selector. | reviewed | MessageMetrics.java |

# See also
* [Ratis server requests](ratis_server.md) - related group
* [Ratis gRPC log appender](ratis_grpc.md) - related group
* [Ratis consensus health (OM, SCM, DataNode)](../topics/ratis-consensus.md) - topic
