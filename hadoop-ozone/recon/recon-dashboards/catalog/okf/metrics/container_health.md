---
type: Ozone Metric Group
title: Recon container health task
description: Success and failure counts and run duration of Recon's container health task, reported by Recon only.
tags:
- recon
- container
- health
- task
x-ozone-group: container_health
x-ozone-services:
- recon
x-ozone-prefixes:
- container_health_task_
x-ozone-aliases:
- ContainerHealthTask
- Recon container health
- health task failure
- recon task run
- unhealthy containers task
- container health scan
- recon task duration
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: use this group for counts of missing or under-replicated containers
  why: it has no container counts, only run results of the task
  instead: SCM groups such as replication_manager, or the Recon container health API
- term: read a flat run_time_ms_avg_time as constant load
  why: runs are infrequent and avg_time keeps its last value between runs
  instead: use increase(run_time_ms_num_ops) to see whether runs happened
x-ozone-prefer:
- For other Recon background tasks use recon_task.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ContainerHealthTask
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/fsck/ContainerHealthTask.java
  title: ContainerHealthTask.java
- id: ContainerHealthTaskMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ContainerHealthTaskMetrics.java
  title: ContainerHealthTaskMetrics.java
---

# Overview

ContainerHealthTaskMetrics is updated by the Recon ContainerHealthTask each time it runs processAll(): run_success_count and run_failure_count count runs that finished or threw, run_time_ms is a MutableRate with one sample per run. It reports whether the task itself runs well, not how many containers are unhealthy. Reported by Recon only; DataNodes and SCM do not have it.

# Use for
* Alert when the Recon container health task fails
* Run count and duration of the task

# Watch out
* Not: use this group for counts of missing or under-replicated containers. Why: it has no container counts, only run results of the task. Instead: SCM groups such as replication_manager, or the Recon container health API.
* Not: read a flat run_time_ms_avg_time as constant load. Why: runs are infrequent and avg_time keeps its last value between runs. Instead: use increase(run_time_ms_num_ops) to see whether runs happened.
* Prefer: For other Recon background tasks use recon_task.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `container_health_task_metrics_run_failure_count` | counter | count | - | Counter: Recon ContainerHealthTask runs that threw an exception from processAll(). | increase() to count failures in a window; alert on > 0. Recon only. | reviewed | ContainerHealthTaskMetrics.java:46 |
| `container_health_task_metrics_run_success_count` | counter | count | - | Counter: Recon ContainerHealthTask runs that completed processAll() without exception. | increase() over the window; compare with run_failure_count. Recon only. | reviewed | ContainerHealthTaskMetrics.java:43 |
| `container_health_task_metrics_run_time_ms` | rate | ms | avg_time, num_ops | MutableRate of Recon ContainerHealthTask run duration in milliseconds, one sample per run (success or failure). | num_ops: rate()/increase() gives run count. avg_time is a gauge in ms (last interval with samples); chart as is, never rate(). Runs are infrequent so it stays flat between runs. | reviewed | ContainerHealthTaskMetrics.java:40 |

# Examples

* Failed task runs per hour (unit `short`)

```promql
increase(container_health_task_metrics_run_failure_count[1h])
```

* Task runs per hour (unit `short`)

```promql
increase(container_health_task_metrics_run_time_ms_num_ops[1h])
```

* Last run duration (unit `ms`)

```promql
container_health_task_metrics_run_time_ms_avg_time
```

# See also
* [Recon task processing](recon_task.md) - related group
* [Recon SCM container sync](recon_scm.md) - related group
* [Replication Manager health](replication_manager.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic

# Sources

* [ContainerHealthTask.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/fsck/ContainerHealthTask.java)
* [ContainerHealthTaskMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ContainerHealthTaskMetrics.java)
