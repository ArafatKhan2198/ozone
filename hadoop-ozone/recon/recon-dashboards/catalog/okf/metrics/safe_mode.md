---
type: Ozone Metric Group
title: SCM safe mode progress
description: Whether SCM is in safe mode and how far each exit rule has progressed (datanodes, containers, pipelines), reported by SCM; use it to see why SCM is stuck in safe mode.
tags:
- scm
- safe-mode
- startup
- containers
- pipelines
x-ozone-group: safe_mode
x-ozone-services:
- scm
x-ozone-prefixes:
- safe_mode_metrics_
x-ozone-aliases:
- safe mode
- SCM stuck in safe mode
- safemode exit
- safe mode rules
- SCM startup
- exit safe mode
- registered datanodes
- healthy pipelines threshold
- container replica threshold
- SCM restart
x-ozone-metrics: 15
x-ozone-review:
  reviewed: 15
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on the current_*_count series
  why: they are progress values, not event rates
  instead: plot as is next to the threshold gauge
- term: scm_safe_mode_exit_duration_ms before the first exit
  why: it stays 0 until SCM has exited safe mode once after this start
  instead: check scm_in_safe_mode first
x-ozone-prefer:
- For registered datanode states after startup use scm_node; for pipeline lifecycle use scm_pipeline.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SafeModeMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/safemode/SafeModeMetrics.java
  title: SafeModeMetrics.java
---

# Overview

SafeModeMetrics, updated by SCMSafeModeManager and its rules (data node, Ratis container, EC container, healthy pipeline
and one-replica pipeline rules), publishes scm_in_safe_mode and the exit duration. For each rule a threshold gauge says
what is required and a current count says how far SCM got. The current counts of the container, datanode and one-replica
pipeline rules only grow during safe mode and restart at 0 when SCM restarts. The healthy pipeline count is a gauge. The
exit duration stays 0 until SCM has left safe mode once after its start.

# Use for
* Is SCM in safe mode now, and for how long
* Which rule blocks the exit (datanodes, containers, pipelines)
* Progress as current count versus threshold
* Time spent in safe mode on the last start

# Watch out
* Not: rate() on the current_*_count series. Why: they are progress values, not event rates. Instead: plot as is next to the threshold gauge.
* Not: scm_safe_mode_exit_duration_ms before the first exit. Why: it stays 0 until SCM has exited safe mode once after this start. Instead: check scm_in_safe_mode first.
* Prefer: For registered datanode states after startup use scm_node; for pipeline lifecycle use scm_pipeline.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `safe_mode_metrics_current_containers_with_ec_data_replica_reported_count` | counter | count | - | Number of EC containers for which at least the minimum number of replicas (the EC data count) has been reported so far during safe mode. MutableCounterLong incremented once per container; it only grows (resets on SCM restart). | Plot as is (it is a progress value, not a rate). Compare with the threshold gauge. | reviewed | SafeModeMetrics.java:57 |
| `safe_mode_metrics_current_containers_with_one_replica_reported_count` | counter | count | - | Number of Ratis containers with at least one replica reported so far during safe mode. Declared as MutableCounterLong and incremented in SafeModeMetrics; it only grows while SCM is in safe mode. | Plot as is, against the threshold gauge. | reviewed | SafeModeMetrics.java:55 |
| `safe_mode_metrics_current_healthy_pipelines_count` | gauge | count | - | Number of healthy pipelines counted so far by the safe mode rule. Both incremented and set directly, so it is a gauge. | Plot as is, against the threshold gauge. | reviewed | SafeModeMetrics.java:62 |
| `safe_mode_metrics_current_pipelines_with_atleast_one_replica_reported_count` | counter | count | - | Number of pipelines with at least one replica reported so far during safe mode. Declared as MutableCounterLong and incremented in SafeModeMetrics; it only grows while SCM is in safe mode. | Plot as is, against the threshold gauge. | reviewed | SafeModeMetrics.java:66 |
| `safe_mode_metrics_current_registered_datanodes_count` | counter | count | - | Number of datanodes registered so far during safe mode. Declared as MutableCounterLong and incremented in SafeModeMetrics; it only grows while SCM is in safe mode. | Plot as is, against the threshold gauge. | reviewed | SafeModeMetrics.java:75 |
| `safe_mode_metrics_last_ec_container_safe_mode_rule_refresh_duration_ms` | gauge | ms | - | Duration in ms of the last incremental refresh of the EC container safe mode rule. | Plot as is. Do not rate() it. | reviewed | SafeModeMetrics.java:80 |
| `safe_mode_metrics_last_ratis_container_safe_mode_rule_refresh_duration_ms` | gauge | ms | - | Duration in ms of the last incremental refresh of the Ratis container safe mode rule. | Plot as is. Do not rate() it. | reviewed | SafeModeMetrics.java:78 |
| `safe_mode_metrics_num_container_safe_mode_rule_refreshes` | counter | count | - | Number of container safe mode rule refresh calls before SCM exits safe mode. | increase()/rate(). | reviewed | SafeModeMetrics.java:82 |
| `safe_mode_metrics_num_container_with_ec_data_replica_reported_threshold` | gauge | count | - | Number of EC containers that must reach their minimum replica count (the EC data count) before SCM can leave safe mode. Recomputed on rule refresh. | Plot as is, with the current count. | reviewed | SafeModeMetrics.java:57 |
| `safe_mode_metrics_num_container_with_one_replica_reported_threshold` | gauge | count | - | Number of Ratis containers that must have at least one replica reported before SCM can leave safe mode. | Plot as is, with the current count. | reviewed | SafeModeMetrics.java:55 |
| `safe_mode_metrics_num_healthy_pipelines_threshold` | gauge | count | - | Number of healthy pipelines required before SCM can leave safe mode. | Plot as is, with the current count. | reviewed | SafeModeMetrics.java:62 |
| `safe_mode_metrics_num_pipelines_with_atleast_one_replica_reported_threshold` | gauge | count | - | Number of pipelines that need at least one replica reported before SCM can leave safe mode. | Plot as is, with the current count. | reviewed | SafeModeMetrics.java:66 |
| `safe_mode_metrics_num_required_datanodes_threshold` | gauge | count | - | Number of registered datanodes required before SCM can leave safe mode. | Plot as is, with the current count. | reviewed | SafeModeMetrics.java:75 |
| `safe_mode_metrics_scm_in_safe_mode` | gauge | bool | - | 1 if SCM is in safe mode, 0 otherwise. | Plot as a state timeline; alert when it is 1 for longer than expected. | reviewed | SafeModeMetrics.java:72 |
| `safe_mode_metrics_scm_safe_mode_exit_duration_ms` | gauge | ms | - | Wall-clock time in ms SCM spent in safe mode for the last exit. Stays 0 until SCM has exited safe mode once after this start. | Plot as is. | reviewed | SafeModeMetrics.java:77 |

# Examples

* SCM in safe mode (unit `short`)

```promql
max by (instance) (safe_mode_metrics_scm_in_safe_mode)
```

* Registered datanodes so far (unit `short`)

```promql
max by (instance) (safe_mode_metrics_current_registered_datanodes_count)
```

* Healthy pipelines count (unit `short`)

```promql
max by (instance) (safe_mode_metrics_current_healthy_pipelines_count)
```

* Last safe mode exit duration (unit `ms`)

```promql
max by (instance) (safe_mode_metrics_scm_safe_mode_exit_duration_ms)
```

# See also
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM pipeline lifecycle](scm_pipeline.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [SCM and Recon event queue backlog](../topics/event-queues.md) - topic
* [SCM pipelines](../topics/scm-pipelines.md) - topic
* [SCM safe mode](../topics/scm-safe-mode.md) - topic

# Sources

* [SafeModeMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/safemode/SafeModeMetrics.java)
