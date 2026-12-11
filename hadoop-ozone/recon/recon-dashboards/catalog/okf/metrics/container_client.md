---
type: Ozone Metric Group
title: Ozone client write and hsync
description: Write chunk volume and hsync/flush latency measured inside Ozone client processes, reported by the S3 Gateway and by DataNodes (EC reconstruction), not DataNode command latency.
tags:
- client
- write
- hsync
- latency
- flush
x-ozone-group: container_client
x-ozone-services:
- datanode
- s3g
x-ozone-prefixes:
- container_client_metrics_
x-ozone-aliases:
- hsync latency
- hflush
- flush latency
- client write chunk
- watchForCommit
- putBlock flush
- client side latency
- write path from client
- hsync to datanode
- hsync to OM
x-ozone-metrics: 40
x-ozone-review:
  reviewed: 40
  low_confidence: 0
  unresolved: 0
  never_update: 5
x-ozone-not:
- term: hsync_*_ns rates as the hsync rate
  why: they are recorded on every flush() and close() of a block stream, not only hsync
  instead: hsync_latency (one sample per KeyOutputStream.hsync call)
- term: average percentile gauges across clients
  why: percentiles cannot be averaged
  instead: chart per instance, or max by (instance)
- term: rate() on the *_latency<window>s_num_ops keys
  why: they are gauges that reset each window
  instead: plot as is to see whether the percentiles have samples
x-ozone-prefer:
- For DataNode-side latency of GetBlock, WriteChunk and PutBlock use storage_container; this group is measured in the client.
- For the Ratis state machine on the DataNode use csm_metrics.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerClientMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/ContainerClientMetrics.java
  title: ContainerClientMetrics.java
- id: BlockOutputStream
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/storage/BlockOutputStream.java
  title: BlockOutputStream.java
- id: ContainerClientMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/ContainerClientMetrics.java
  title: ContainerClientMetrics.java
- id: BlockOutputStreamEntry
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/BlockOutputStreamEntry.java
  title: BlockOutputStreamEntry.java
- id: BlockOutputStreamEntryPool
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/BlockOutputStreamEntryPool.java
  title: BlockOutputStreamEntryPool.java
- id: KeyOutputStream
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/KeyOutputStream.java
  title: KeyOutputStream.java
---

# Overview

ContainerClientMetrics is a per-process singleton created by the Ozone client (RpcClient, as in the S3 Gateway) and by the DataNode EC reconstruction coordinator, and updated by BlockOutputStream, BlockOutputStreamEntry and KeyOutputStream. It counts writeChunk calls and bytes, flushes triggered by a full buffer, and times the pieces of hsync and flush: hsync_latency (only the hsyncKey step of KeyOutputStream.hsync), om_hsync_latency (the OM call), dn_hsync_latency (the DataNode hsync of the block stream, not included in hsync_latency), and the phases inside BlockOutputStream (send, wait for flush, watchForCommit). Latencies are reported both as rate stats (num_ops, avg_time) and as quantile gauges over 60, 300 and 900 second windows, each with a matching num_ops gauge for the window sample count. The series belong to the client process that hosts the client, so there is one set per client instance.

# Use for
* Client write chunk calls and bytes per second
* hsync latency percentiles seen by the client: OM call (om_hsync_latency) and DataNode call (dn_hsync_latency)
* Time spent waiting for Ratis watchForCommit on putBlock
* How often writes flush because the buffer filled

# Watch out
* Not: hsync_*_ns rates as the hsync rate. Why: they are recorded on every flush() and close() of a block stream, not only hsync. Instead: hsync_latency (one sample per KeyOutputStream.hsync call).
* Not: average percentile gauges across clients. Why: percentiles cannot be averaged. Instead: chart per instance, or max by (instance).
* Not: rate() on the *_latency<window>s_num_ops keys. Why: they are gauges that reset each window. Instead: plot as is to see whether the percentiles have samples.
* Prefer: For DataNode-side latency of GetBlock, WriteChunk and PutBlock use storage_container; this group is measured in the client.
* Prefer: For the Ratis state machine on the DataNode use csm_metrics.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_client_metrics_dn_hsync_latency` | quantiles | ns | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Client hsync latency to the datanode (BlockOutputStreamEntry.hsync), quantiles over the window. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_dn_hsync_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of dn_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_dn_hsync_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of dn_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_dn_hsync_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of dn_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_flushes_during_write` | counter | ops | - | Count of putBlock flushes triggered by the write path when a buffer fills (every flushPeriod buffers). | rate() or increase(); sum across clients if needed. | reviewed | BlockOutputStream.java:405 |
| `container_client_metrics_get_block_latency` | quantiles | us | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Intended GetBlock latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. Expect no data. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_get_block_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of get_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_block_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of get_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_block_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of get_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_committed_block_length_latency` | quantiles | us | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Intended GetCommittedBlockLength latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. Expect no data. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_get_committed_block_length_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of get_committed_block_length_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_committed_block_length_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of get_committed_block_length_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_committed_block_length_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of get_committed_block_length_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_small_file_latency` | quantiles | us | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Intended GetSmallFile latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. Expect no data. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_get_small_file_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of get_small_file_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_small_file_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of get_small_file_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_get_small_file_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of get_small_file_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_hsync_latency` | quantiles | ns | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Client latency of the hsyncKey step of KeyOutputStream.hsync (the DataNode part and flush run outside this timer), quantiles over the window. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_hsync_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_hsync_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_hsync_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_hsync_send_write_chunk_ns` | rate | ns | avg_time, num_ops | Time to build and send the writeChunk/putBlock part of handleFlushInternalSynchronized in BlockOutputStream (excludes waiting for commit). Recorded on every flush() and close(), not only hsync. Sampled values are nanoseconds. | rate() on num_ops for flush call rate (not hsync only). avg_time is a gauge: plot as is, never rate(); weight by num_ops rate to combine clients. | reviewed | BlockOutputStream.java:779 |
| `container_client_metrics_hsync_synchronized_work_ns` | rate | ns | avg_time, num_ops | Time spent in BlockOutputStream.handleFlushInternalSynchronized (captureLatencyNs). Recorded on every flush() and close() of a block stream, not only hsync. Sampled values are nanoseconds. | rate() on num_ops for flush call rate (not hsync only). avg_time is a gauge: plot as is, never rate(); weight by num_ops rate to combine clients. | reviewed | BlockOutputStream.java:699 |
| `container_client_metrics_hsync_wait_for_flush_ns` | rate | ns | avg_time, num_ops | Time handleFlushInternal waited for the pending flush future in BlockOutputStream. Recorded on every flush() and close() that has a pending future, not only hsync. Sampled values are nanoseconds. | rate() on num_ops for flush call rate (not hsync only). avg_time is a gauge: plot as is, never rate(); weight by num_ops rate to combine clients. | reviewed | BlockOutputStream.java:707 |
| `container_client_metrics_hsync_watch_for_commit_ns` | rate | ns | avg_time, num_ops | Time of each Ratis watchForCommit in BlockOutputStream, from start until the reply completes (success or failure). Recorded for every putBlock, including write-path flushes (flushPeriod) and retries, not only hsync. Sampled values are nanoseconds. | rate() on num_ops for flush call rate (not hsync only). avg_time is a gauge: plot as is, never rate(); weight by num_ops rate to combine clients. | reviewed | BlockOutputStream.java:544 |
| `container_client_metrics_list_block_latency` | quantiles | us | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Intended ListBlock latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. Expect no data. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_list_block_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of list_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_list_block_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of list_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_list_block_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of list_block_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_om_hsync_latency` | quantiles | ns | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Client hsync latency of the OM call (hsync/commit key to OM), quantiles over the window. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_om_hsync_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of om_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_om_hsync_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of om_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_om_hsync_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of om_hsync_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_read_chunk_latency` | quantiles | us | percentiles 300s: 50,75,90,95,99, percentiles 60s: 50,75,90,95,99, percentiles 900s: 50,75,90,95,99 | Intended ReadChunk latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. | Plot each percentile gauge per node (client process). Never average or rate() across nodes. Check the matching num_ops gauge for samples. Expect no data. | reviewed | ContainerClientMetrics.java:152 |
| `container_client_metrics_read_chunk_latency300s_num_ops` | gauge | count | - | Number of samples in the 300s quantile window of read_chunk_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_read_chunk_latency60s_num_ops` | gauge | count | - | Number of samples in the 60s quantile window of read_chunk_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_read_chunk_latency900s_num_ops` | gauge | count | - | Number of samples in the 900s quantile window of read_chunk_latency. It is a gauge, reset each window, not a running total. | Plot as is per node; do not rate(). Use it to tell whether the percentile gauges are based on any samples. | reviewed | ContainerClientMetrics.java |
| `container_client_metrics_total_write_chunk_bytes` | counter | bytes | - | Total bytes sent in writeChunk calls by this client process, incremented in recordWriteChunk. | rate() or increase(); sum across clients if needed. | reviewed | ContainerClientMetrics.java:219 |
| `container_client_metrics_total_write_chunk_calls` | counter | ops | - | Total writeChunk calls made by this client process, incremented in recordWriteChunk. | rate() or increase(); sum across clients if needed. | reviewed | ContainerClientMetrics.java:218 |
| `container_client_metrics_write_chunks_during_write` | counter | ops | - | Count of writeChunk calls triggered from write() because the current buffer became full. | rate() or increase(); sum across clients if needed. | reviewed | BlockOutputStream.java:360 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `container_client_metrics_get_block_latency` | Intended GetBlock latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. |
| `container_client_metrics_get_committed_block_length_latency` | Intended GetCommittedBlockLength latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. |
| `container_client_metrics_get_small_file_latency` | Intended GetSmallFile latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. |
| `container_client_metrics_list_block_latency` | Intended ListBlock latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. |
| `container_client_metrics_read_chunk_latency` | Intended ReadChunk latency quantiles. The add method has no caller in the repo, so it stays empty. Percentile gauges are named <interval>s<NN>th_percentile_latency for intervals 60, 300, 900 seconds. |

# Examples

* Client write chunk bytes per second (unit `Bps`)

```promql
sum by (instance) (rate(container_client_metrics_total_write_chunk_bytes[1m]))
```

* hsync (hsyncKey step) p99 latency per client, 60s window (unit `ns`)

```promql
max by (instance) (container_client_metrics_hsync_latency60s99th_percentile_latency)
```

* watchForCommit average latency per client (unit `ns`)

```promql
sum by (instance) (rate(container_client_metrics_hsync_watch_for_commit_ns_num_ops[1m]) * container_client_metrics_hsync_watch_for_commit_ns_avg_time) / sum by (instance) (rate(container_client_metrics_hsync_watch_for_commit_ns_num_ops[1m]))
```

* Flushes forced by a full buffer per second (unit `ops`)

```promql
sum by (instance) (rate(container_client_metrics_flushes_during_write[1m]))
```

# See also
* [DataNode container operations](storage_container.md) - related group
* [DataNode Ratis state machine](csm_metrics.md) - related group
* [OM client protocol and client latency](om_client.md) - related group
* [DataNode read path](../topics/datanode-read-path.md) - topic
* [DataNode write path](../topics/datanode-write-path.md) - topic

# Sources

* [ContainerClientMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/ContainerClientMetrics.java)
* [BlockOutputStream.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/storage/BlockOutputStream.java)
* [ContainerClientMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/client/src/main/java/org/apache/hadoop/hdds/scm/ContainerClientMetrics.java)
* [BlockOutputStreamEntry.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/BlockOutputStreamEntry.java)
* [BlockOutputStreamEntryPool.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/BlockOutputStreamEntryPool.java)
* [KeyOutputStream.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/client/src/main/java/org/apache/hadoop/ozone/client/io/KeyOutputStream.java)
