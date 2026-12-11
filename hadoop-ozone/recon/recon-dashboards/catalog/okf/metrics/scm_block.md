---
type: Ozone Metric Group
title: SCM block deletion and block RPC
description: Block deletion pipeline of SCM (transactions, commands to datanodes, ACKs, pending backlog) and the OM to SCM block location RPC, reported by SCM.
tags:
- scm
- block
- deletion
- delete
- protocol
x-ozone-group: scm_block
x-ozone-services:
- scm
x-ozone-prefixes:
- scm_block_deleting_
- scm_block_location_
x-ozone-aliases:
- block deletion
- deleted block log
- delete transactions
- pending deletes
- delete backlog
- deletion command
- delete ACK
- block allocation RPC
- ScmBlockLocationProtocol
- SCMBlockDeletingService
- OM to SCM block RPC
x-ozone-metrics: 19
x-ozone-review:
  reviewed: 19
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum the pending-deletion gauges across SCMs
  why: the service and its counters run on the leader only, and the backlog gauges are meant to be read on the leader
  instead: max across SCMs
- term: num_block_added_for_deletion_to_dn as a gauge
  why: it is declared a gauge but only increases
  instead: rate() or increase()
- term: scm_block_location_protocol_time as latency
  why: it is a sum of milliseconds per type
  instead: rate(time) / rate(counter) by type
x-ozone-prefer:
- For allocateBlock and deleteKeyBlocks latency use scm_performance; this group counts the RPCs by type.
- For the OM side of key deletion use deleting_service; for the datanode side use block_deleting.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ScmBlockDeletingServiceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/block/ScmBlockDeletingServiceMetrics.java
  title: ScmBlockDeletingServiceMetrics.java
- id: ProtocolMessageMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java
  title: ProtocolMessageMetrics.java
- id: SCMBlockProtocolServer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMBlockProtocolServer.java
  title: SCMBlockProtocolServer.java
---

# Overview

ScmBlockDeletingServiceMetrics is updated by SCMBlockDeletingService and the deleted-block log. Delete transactions are
created from OM key deletes, assigned to datanodes in scans (some skipped for open containers or missing replicas),
sent as delete commands, then ACKed and removed once complete. The gauges for pending transactions, blocks and bytes are
read from the deleted-block log summary at each snapshot. Only the SCM leader runs the service. The
scm_block_location_protocol_* series come from ProtocolMessageMetrics of the OM to SCM block RPC server, one series per
message type in the type label.

# Use for
* Delete backlog (pending transactions, blocks and bytes) on the SCM leader
* Delete transactions created versus completed
* Delete commands sent and their success or failure ACKs
* OM to SCM block RPC rate and mean latency by type (allocate, delete)

# Watch out
* Not: sum the pending-deletion gauges across SCMs. Why: the service and its counters run on the leader only, and the backlog gauges are meant to be read on the leader. Instead: max across SCMs.
* Not: num_block_added_for_deletion_to_dn as a gauge. Why: it is declared a gauge but only increases. Instead: rate() or increase().
* Not: scm_block_location_protocol_time as latency. Why: it is a sum of milliseconds per type. Instead: rate(time) / rate(counter) by type.
* Prefer: For allocateBlock and deleteKeyBlocks latency use scm_performance; this group counts the RPCs by type.
* Prefer: For the OM side of key deletion use deleting_service; for the datanode side use block_deleting.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_block_deleting_service_block_size_of_all_deletion_transactions` | gauge | bytes | - | Total size of blocks in all pending delete transactions (unreplicated size). | Value read from the deleted-block log summary at each snapshot. Plot as is on the SCM leader. Series is absent when the summary is null. | reviewed | ScmBlockDeletingServiceMetrics.java:288 |
| `scm_block_deleting_service_num_block_added_for_deletion_to_dn` | counter | count | - | Blocks sent to datanodes for deletion. Declared as a gauge but only incremented (incr), so it behaves as a counter since start. | Treat as a counter: rate() or increase(), despite the gauge type. | reviewed | ScmBlockDeletingServiceMetrics.java:101 |
| `scm_block_deleting_service_num_block_deletion_command_failure` | counter | count | - | Failure ACKs received for delete commands. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:73 |
| `scm_block_deleting_service_num_block_deletion_command_sent` | counter | count | - | Delete commands sent from SCM to datanodes. Each command can carry several delete transactions. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:67 |
| `scm_block_deleting_service_num_block_deletion_command_success` | counter | count | - | Success ACKs received for delete commands. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:70 |
| `scm_block_deleting_service_num_block_deletion_transaction_completed` | counter | count | - | Delete transactions removed from the SCM deleted-block DB after completion. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:86 |
| `scm_block_deleting_service_num_block_deletion_transaction_created` | counter | count | - | Delete transactions added to the SCM deleted-block DB (from OM key deletes). | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:89 |
| `scm_block_deleting_service_num_block_deletion_transaction_data_nodes` | gauge | count | - | Number of datanodes in the delete transactions of the latest scan; set by the deleting service, not accumulated. | Plot as is on the SCM leader. | reviewed | ScmBlockDeletingServiceMetrics.java:98 |
| `scm_block_deleting_service_num_block_deletion_transaction_failure_on_datanodes` | counter | count | - | Delete transactions that a datanode reported as failed. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:83 |
| `scm_block_deleting_service_num_block_deletion_transaction_success_on_datanodes` | counter | count | - | Delete transactions that a datanode reported as executed successfully. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:80 |
| `scm_block_deleting_service_num_block_deletion_transactions` | gauge | count | - | Delete transactions currently stored in the SCM DB (pending), from the deleted-block log summary. | Value read from the deleted-block log summary at each snapshot. Plot as is on the SCM leader. Series is absent when the summary is null. | reviewed | ScmBlockDeletingServiceMetrics.java:284 |
| `scm_block_deleting_service_num_block_deletion_transactions_on_datanodes` | counter | count | - | Delete transactions sent to datanodes, counted per datanode. A transaction sent to 3 replicas counts 3 times, and a resend counts again. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:77 |
| `scm_block_deleting_service_num_block_of_all_deletion_transactions` | gauge | count | - | Blocks in all delete transactions currently in the SCM DB. | Value read from the deleted-block log summary at each snapshot. Plot as is on the SCM leader. Series is absent when the summary is null. | reviewed | ScmBlockDeletingServiceMetrics.java:286 |
| `scm_block_deleting_service_num_processed_transactions` | counter | count | - | Delete transactions newly assigned to at least one datanode during scans (not duplicates of an already-sent command). | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:95 |
| `scm_block_deleting_service_num_skipped_transactions` | counter | count | - | Transactions skipped during a scan because the container is open or has inadequate replicas. | Counter since SCM start (resets on SCM restart). Use rate() or increase(); per SCM, in HA only the leader moves. | reviewed | ScmBlockDeletingServiceMetrics.java:92 |
| `scm_block_deleting_service_replicated_block_size_of_all_deletion_transactions` | gauge | bytes | - | Total replicated size of blocks in all pending delete transactions. | Value read from the deleted-block log summary at each snapshot. Plot as is on the SCM leader. Series is absent when the summary is null. | reviewed | ScmBlockDeletingServiceMetrics.java:290 |
| `scm_block_location_protocol_concurrency` | gauge | count | - | Number of requests being processed right now by ScmBlockLocationProtocol (OM to SCM block requests). Reported through addCounter but the value goes up and down, so it is a gauge. | Plot as is, or max_over_time. Do not rate(). | reviewed | SCMBlockProtocolServer.java:137 |
| `scm_block_location_protocol_counter` | counter | ops | - | Number of calls handled for ScmBlockLocationProtocol (OM to SCM block requests), one series per message type (label type). | rate() or increase(), by type label. Sum across type for the total. | reviewed | SCMBlockProtocolServer.java:137 |
| `scm_block_location_protocol_time` | counter | ms | - | Sum of call durations for ScmBlockLocationProtocol (OM to SCM block requests), one series per message type. Measured with Time.monotonicNow(), so milliseconds. | rate(time)/rate(counter) by type gives mean latency in ms over the window. Do not plot raw. | reviewed | SCMBlockProtocolServer.java:137 |

# Examples

* Pending delete transactions (unit `short`)

```promql
max(scm_block_deleting_service_num_block_deletion_transactions)
```

* Delete transactions created per second (unit `ops`)

```promql
max(rate(scm_block_deleting_service_num_block_deletion_transaction_created[5m]))
```

* Delete transactions completed per second (unit `ops`)

```promql
max(rate(scm_block_deleting_service_num_block_deletion_transaction_completed[5m]))
```

* Block location RPC per second by type (unit `ops`)

```promql
sum by (type) (rate(scm_block_location_protocol_counter[1m]))
```

* Pending delete bytes (unreplicated) (unit `bytes`)

```promql
max(scm_block_deleting_service_block_size_of_all_deletion_transactions)
```

# See also
* [SCM block allocation and key delete latency](scm_performance.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [DataNode block deletion](block_deleting.md) - related group
* [OM key and directory deletion](deleting_service.md) - related group
* [SCM block allocation and deletion](../topics/scm-block-allocation-deletion.md) - topic

# Sources

* [ScmBlockDeletingServiceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/block/ScmBlockDeletingServiceMetrics.java)
* [ProtocolMessageMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/ProtocolMessageMetrics.java)
* [SCMBlockProtocolServer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/server/SCMBlockProtocolServer.java)
