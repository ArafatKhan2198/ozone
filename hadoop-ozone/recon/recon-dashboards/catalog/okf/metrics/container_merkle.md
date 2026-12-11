---
type: Ozone Metric Group
title: Container Merkle tree reconciliation
description: DataNode metrics for container checksum (Merkle tree) file read, write, merge and peer diff, plus the corrupt, missing and diverged blocks and chunks that reconciliation found.
tags:
- datanode
- reconciliation
- merkle
- checksum
- repair
x-ozone-group: container_merkle
x-ozone-services:
- datanode
x-ozone-prefixes:
- container_merkle_tree_
x-ozone-aliases:
- Merkle tree
- container reconciliation
- container checksum
- checksum file
- replica mismatch
- replica diff
- corrupt chunks
- missing blocks
- container repair
- data scrub repair
x-ozone-metrics: 13
x-ozone-review:
  reviewed: 13
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: merkle_tree_create_latency_ns as the time to hash container data
  why: it times only the merge of the incoming tree into the on-disk tree
  instead: use it as merge cost per checksum file write
- term: no_repair_container_diff increase as a problem signal
  why: it counts diffs where replicas were already consistent
  instead: alert on num_repair_container_diff and the failure counters
x-ozone-prefer:
- For the on-demand scanner that marks containers unhealthy use on_demand, and for the background data scanner use container_data; this group covers reconciliation of replicas.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerChecksumTreeManager
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/checksum/ContainerChecksumTreeManager.java
  title: ContainerChecksumTreeManager.java
- id: ContainerMerkleTreeMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/checksum/ContainerMerkleTreeMetrics.java
  title: ContainerMerkleTreeMetrics.java
---

# Overview

ContainerMerkleTreeMetrics is updated by ContainerChecksumTreeManager on every DataNode. The four *_latency_ns stats time reading, writing, merging (create) and diffing the container checksum file, one sample per call and also when the call fails. The merkle_tree_create_latency_ns stat times only the merge of the incoming tree into the on-disk tree inside a write, not hashing of container data. A diff against a peer ends as num_no_repair_container_diff or num_repair_container_diff, or as num_merkle_tree_diff_failure when it throws. The corrupt, missing and diverged-deleted counters are increased only for diffs that ended as repair needed.

# Use for
* Is container reconciliation finding mismatched replicas, and how many chunks or blocks
* Share of Merkle tree diffs that needed repair versus clean
* Failures reading, writing or diffing container checksum files
* Latency of checksum file read and write per DataNode

# Watch out
* Not: merkle_tree_create_latency_ns as the time to hash container data. Why: it times only the merge of the incoming tree into the on-disk tree. Instead: use it as merge cost per checksum file write.
* Not: no_repair_container_diff increase as a problem signal. Why: it counts diffs where replicas were already consistent. Instead: alert on num_repair_container_diff and the failure counters.
* Prefer: For the on-demand scanner that marks containers unhealthy use on_demand, and for the background data scanner use container_data; this group covers reconciliation of replicas.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_merkle_tree_metrics_merkle_tree_create_latency_ns` | rate | ns | avg_time, num_ops | MutableRate of the time in nanoseconds spent merging the incoming Merkle tree into the tree read from disk, one sample per write of the checksum file (scanner, reconciliation or block deletion). It does not time hashing container data; recorded even if the merge throws. | num_ops: rate() for call frequency. avg_time is a gauge in ns (last interval with samples); chart per node, never rate(). Weight by rate(num_ops) to combine nodes. | reviewed | ContainerMerkleTreeMetrics.java:67 |
| `container_merkle_tree_metrics_merkle_tree_diff_latency_ns` | rate | ns | avg_time, num_ops | MutableRate of the time in nanoseconds to compare this datanode's Merkle tree against a peer's (container reconciliation), one sample per call (recorded even if the call fails). | num_ops: rate() for call frequency. avg_time is a gauge in ns (last interval with samples); chart per node, never rate(). Weight by rate(num_ops) to combine nodes. | reviewed | ContainerMerkleTreeMetrics.java:70 |
| `container_merkle_tree_metrics_merkle_tree_read_latency_ns` | rate | ns | avg_time, num_ops | MutableRate of the time in nanoseconds to read the container checksum (Merkle tree) file, one sample per call (recorded even if the call fails). | num_ops: rate() for call frequency. avg_time is a gauge in ns (last interval with samples); chart per node, never rate(). Weight by rate(num_ops) to combine nodes. | reviewed | ContainerMerkleTreeMetrics.java:64 |
| `container_merkle_tree_metrics_merkle_tree_write_latency_ns` | rate | ns | avg_time, num_ops | MutableRate of the time in nanoseconds to write the container checksum (Merkle tree) file atomically, one sample per call (recorded even if the call fails). | num_ops: rate() for call frequency. avg_time is a gauge in ns (last interval with samples); chart per node, never rate(). Weight by rate(num_ops) to combine nodes. | reviewed | ContainerMerkleTreeMetrics.java:61 |
| `container_merkle_tree_metrics_num_corrupt_chunks_identified` | counter | count | - | Counter: corrupt chunks found by Merkle tree diffs that needed repair, summed over diffs. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:55 |
| `container_merkle_tree_metrics_num_diverged_deleted_blocks_identified` | counter | count | - | Counter: blocks whose deletion state differs between replicas, summed over diffs needing repair. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:58 |
| `container_merkle_tree_metrics_num_merkle_tree_diff_failure` | counter | count | - | Counter: Merkle tree diffs that failed with an IOException. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:40 |
| `container_merkle_tree_metrics_num_merkle_tree_read_failure` | counter | count | - | Counter: failures reading a container Merkle tree/checksum file. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:37 |
| `container_merkle_tree_metrics_num_merkle_tree_write_failure` | counter | count | - | Counter: failures writing a container Merkle tree/checksum file. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:34 |
| `container_merkle_tree_metrics_num_missing_blocks_identified` | counter | count | - | Counter: blocks missing on this replica that a peer has, summed over diffs needing repair. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:49 |
| `container_merkle_tree_metrics_num_missing_chunks_identified` | counter | count | - | Counter: chunks missing on this replica that a peer has, summed over diffs needing repair. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:52 |
| `container_merkle_tree_metrics_num_no_repair_container_diff` | counter | count | - | Counter: successful Merkle tree diffs whose report said no repair is needed. | increase()/rate() per node; sum across nodes. Nonzero means diffs found replicas already consistent; compare with num_repair_container_diff. | reviewed | ContainerMerkleTreeMetrics.java:43 |
| `container_merkle_tree_metrics_num_repair_container_diff` | counter | count | - | Counter: successful Merkle tree diffs whose report said repair is needed. The corrupt/missing/diverged counters are incremented only in this case. | increase()/rate() per node; sum across nodes. Nonzero rates mean reconciliation found problems. | reviewed | ContainerMerkleTreeMetrics.java:46 |

# Examples

* Diffs needing repair per DataNode (unit `short`)

```promql
sum by (instance) (increase(container_merkle_tree_metrics_num_repair_container_diff[5m]))
```

* Missing and corrupt chunks found by reconciliation (unit `short`)

```promql
sum(increase(container_merkle_tree_metrics_num_missing_chunks_identified[5m])) + sum(increase(container_merkle_tree_metrics_num_corrupt_chunks_identified[5m]))
```

* Checksum file write latency per DataNode (unit `ns`)

```promql
max by (instance) (container_merkle_tree_metrics_merkle_tree_write_latency_ns_avg_time)
```

* Merkle tree failures (diff, read, write) (unit `short`)

```promql
sum(increase(container_merkle_tree_metrics_num_merkle_tree_diff_failure[5m])) + sum(increase(container_merkle_tree_metrics_num_merkle_tree_read_failure[5m])) + sum(increase(container_merkle_tree_metrics_num_merkle_tree_write_failure[5m]))
```

# See also
* [On-demand container scanner](on_demand.md) - related group
* [DataNode container data scanner](container_data.md) - related group
* [DataNode replication supervisor](replication_supervisor.md) - related group
* [DataNode container operations](storage_container.md) - related group
* [DataNode container replication and reconstruction](../topics/datanode-container-replication.md) - topic

# Sources

* [ContainerChecksumTreeManager.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/checksum/ContainerChecksumTreeManager.java)
* [ContainerMerkleTreeMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/container-service/src/main/java/org/apache/hadoop/ozone/container/checksum/ContainerMerkleTreeMetrics.java)
