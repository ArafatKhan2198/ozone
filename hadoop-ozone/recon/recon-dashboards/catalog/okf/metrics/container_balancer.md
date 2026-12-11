---
type: Ozone Metric Group
title: Container balancer progress
description: 'Progress of the SCM container balancer: iterations, container moves scheduled, completed, failed or timed out, data moved and datanodes still unbalanced. Reported by the SCM leader.'
tags:
- scm
- balancer
- container-moves
- leader
x-ozone-group: container_balancer
x-ozone-services:
- scm
x-ozone-prefixes:
- container_balancer_metrics_
x-ozone-aliases:
- container balancer
- rebalance containers
- data moved
- container moves
- unbalanced datanodes
- over-utilized
- under-utilized
- balancer iteration
- ozone admin containerbalancer
x-ozone-metrics: 15
x-ozone-review:
  reviewed: 15
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() or increase() on *_in_latest_iteration values
  why: they are reset to 0 every iteration, resets are not restarts
  instead: plot as is
- term: data_size_moved_gb as bytes
  why: the unit is GB, truncated per iteration, so small moves read 0
  instead: data_size_moved_bytes_in_latest_iteration for bytes
- term: sum across SCMs
  why: only the SCM running the balancer has non-zero values
  instead: use max across SCMs
x-ozone-prefer:
- For datanode disk usage and imbalance itself use datanode_storage or scm_node; this group only reports balancer actions.
- For moving containers between disks of one datanode use disk_balancer.
- For the replication commands the moves create use replication_manager.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerBalancerTask
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerTask.java
  title: ContainerBalancerTask.java
- id: ContainerBalancerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerMetrics.java
  title: ContainerBalancerMetrics.java
- id: ContainerBalancerMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerMetrics.java
  title: ContainerBalancerMetrics.java
---

# Overview

ContainerBalancerMetrics is updated by ContainerBalancerTask on the SCM that runs the balancer (the leader). Totals (num_iterations, num_container_moves_*, data_size_moved_gb) are counters added to at the end of each iteration. The *_in_latest_iteration and unbalanced values are reset to 0 at the start of each iteration, so although Prometheus types some as counters they behave as gauges. GB values are truncated to whole GB.

# Use for
* Is the balancer running and how many iterations it finished
* Container moves completed, failed and timed out over time
* Data moved in the latest iteration
* How many datanodes are still unbalanced and how much data causes it

# Watch out
* Not: rate() or increase() on *_in_latest_iteration values. Why: they are reset to 0 every iteration, resets are not restarts. Instead: plot as is.
* Not: data_size_moved_gb as bytes. Why: the unit is GB, truncated per iteration, so small moves read 0. Instead: data_size_moved_bytes_in_latest_iteration for bytes.
* Not: sum across SCMs. Why: only the SCM running the balancer has non-zero values. Instead: use max across SCMs.
* Prefer: For datanode disk usage and imbalance itself use datanode_storage or scm_node; this group only reports balancer actions.
* Prefer: For moving containers between disks of one datanode use disk_balancer.
* Prefer: For the replication commands the moves create use replication_manager.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_balancer_metrics_data_size_moved_bytes_in_latest_iteration` | gauge | bytes | - | Bytes of container data successfully moved in the current or latest balancer iteration. Prometheus reports it as a counter, but it is reset to 0 at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate() or increase() it, since resets are not process restarts. Only the active balancer SCM has non-zero values. | reviewed | ContainerBalancerMetrics.java:42 |
| `container_balancer_metrics_data_size_moved_gb` | counter | other | - | Total GB moved across all balancer iterations. Each iteration adds the latest-iteration GB value, which is bytes divided by 1 GB with integer truncation. | increase() over a range on the SCM leader. Unit is GB (not bytes); small moves under 1 GB per iteration round to 0. | reviewed | ContainerBalancerMetrics.java:75 |
| `container_balancer_metrics_data_size_moved_gb_in_latest_iteration` | gauge | other | - | GB moved in the latest iteration, computed at the end of the iteration as bytes moved divided by 1 GB (integer truncation). Reset to 0 at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate(). Unit is GB. It reads 0 while an iteration is in progress. | reviewed | ContainerBalancerMetrics.java:39 |
| `container_balancer_metrics_data_size_unbalanced_gb` | gauge | other | - | GB of data that causes imbalance, taken as the larger of the total over-utilized bytes and the total under-utilized bytes in the latest iteration. Reset at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate(). Unit is GB. | reviewed | ContainerBalancerMetrics.java:60 |
| `container_balancer_metrics_num_container_moves_completed` | counter | count | - | Total container moves that completed across all balancer iterations. Each iteration adds its latest-iteration value at the end. | increase() or rate() on the SCM leader. | reviewed | ContainerBalancerMetrics.java:67 |
| `container_balancer_metrics_num_container_moves_completed_in_latest_iteration` | gauge | count | - | Container moves that completed in the current or latest iteration. Reset to 0 at the start of each iteration, so it behaves as a gauge. Part of `container_balancer_metrics_num_container_moves_scheduled_in_latest_iteration`. | Plot as is on the SCM leader. Do not rate() or increase(). | reviewed | ContainerBalancerMetrics.java:46 |
| `container_balancer_metrics_num_container_moves_failed` | counter | count | - | Total container moves that failed (any non-timeout failure result) across all balancer iterations. Each iteration adds its latest-iteration value at the end. | increase() or rate() on the SCM leader. | reviewed | ContainerBalancerMetrics.java:79 |
| `container_balancer_metrics_num_container_moves_failed_in_latest_iteration` | gauge | count | - | Container moves that failed in the current or latest iteration (any failure result other than timeout, plus exceptions while scheduling). Reset to 0 at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate() or increase(). | reviewed | ContainerBalancerMetrics.java:83 |
| `container_balancer_metrics_num_container_moves_scheduled` | counter | count | - | Total container moves scheduled across all balancer iterations. Each iteration adds its latest-iteration value at the end. | increase() or rate() on the SCM leader. | reviewed | ContainerBalancerMetrics.java:91 |
| `container_balancer_metrics_num_container_moves_scheduled_in_latest_iteration` | gauge | count | - | Container moves scheduled in the current or latest iteration. Incremented as each move is submitted and reset to 0 at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate() or increase(). | reviewed | ContainerBalancerMetrics.java:87 |
| `container_balancer_metrics_num_container_moves_timeout` | counter | count | - | Total container moves that timed out (replication or deletion timeout) across all balancer iterations. Each iteration adds its latest-iteration value at the end. | increase() or rate() on the SCM leader. | reviewed | ContainerBalancerMetrics.java:71 |
| `container_balancer_metrics_num_container_moves_timeout_in_latest_iteration` | gauge | count | - | Container moves that timed out in the current or latest iteration. Reset to 0 at the start of each iteration, so it behaves as a gauge. Part of `container_balancer_metrics_num_container_moves_scheduled_in_latest_iteration`. | Plot as is on the SCM leader. Do not rate() or increase(). | reviewed | ContainerBalancerMetrics.java:50 |
| `container_balancer_metrics_num_datanodes_involved_in_latest_iteration` | gauge | count | - | Number of datanodes involved (as source or target) in moves in the latest iteration. Set at the end of the iteration and reset at the start of the next, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate(). | reviewed | ContainerBalancerMetrics.java:57 |
| `container_balancer_metrics_num_datanodes_unbalanced` | gauge | count | - | Number of datanodes found over- or under-utilized beyond the threshold in the current iteration. Reset at the start of each iteration, so it behaves as a gauge. | Plot as is on the SCM leader. Do not rate(). | reviewed | ContainerBalancerMetrics.java:63 |
| `container_balancer_metrics_num_iterations` | counter | count | - | Number of balancer iterations finished since SCM startup. Incremented after each iteration returns, not when it starts. | increase() or rate() on the SCM leader. | reviewed | ContainerBalancerMetrics.java:53 |

# Examples

* Container moves completed per hour (use max across SCMs) (unit `short`)

```promql
max(increase(container_balancer_metrics_num_container_moves_completed[1h]))
```

* Container moves failed and timed out per hour (use max across SCMs) (unit `short`)

```promql
max(increase(container_balancer_metrics_num_container_moves_failed[1h])) + max(increase(container_balancer_metrics_num_container_moves_timeout[1h]))
```

* Data moved in latest iteration (use max across SCMs) (unit `bytes`)

```promql
max(container_balancer_metrics_data_size_moved_bytes_in_latest_iteration)
```

* Datanodes still unbalanced (use max across SCMs) (unit `short`)

```promql
max(container_balancer_metrics_num_datanodes_unbalanced)
```

# See also
* [Replication Manager health](replication_manager.md) - related group
* [DataNode total Ozone storage](datanode_storage.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [DataNode disk balancer](disk_balancer.md) - related group
* [SCM container balancer](../topics/scm-container-balancer.md) - topic
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic

# Sources

* [ContainerBalancerTask.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerTask.java)
* [ContainerBalancerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerMetrics.java)
* [ContainerBalancerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/balancer/ContainerBalancerMetrics.java)
