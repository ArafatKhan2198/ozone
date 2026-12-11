---
type: Ozone Metric Group
title: SCM container report stats (unused)
description: Legacy SCMMetrics container report size, read and write byte and count series on SCM; none of them is updated, so it is only here to explain why they stay 0.
tags:
- scm
- container
- report
- legacy
- unused
x-ozone-group: scm_metrics
x-ozone-services:
- scm
x-ozone-prefixes:
- scm_metrics_container_
- scm_metrics_last_
x-ozone-aliases:
- container report size
- container report used
- last container report
- report read bytes
- report write bytes
- SCMMetrics
- report key count
- container stat
x-ozone-metrics: 14
x-ozone-review:
  reviewed: 14
  low_confidence: 0
  unresolved: 0
  never_update: 14
x-ozone-not:
- term: chart any scm_metrics series
  why: no code updates them, they are always 0
  instead: scm_container_manager_metrics_num_container_reports_processed_successful and the report failure counters in scm_container
x-ozone-prefer:
- For container report processing and container counts use scm_container.
- For datanode capacity and usage use scm_node.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SCMMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/metrics/SCMMetrics.java
  title: SCMMetrics.java
---

# Overview

SCMMetrics defines running totals and last-report values for container report size, used bytes, key count and read and
write bytes and counts, with incrContainerStat, decrContainerStat and setLastContainerStat. Nothing in the SCM main code
calls these methods, so every series in this group stays at 0. Container report volume is measured by the
scm_container_manager_metrics_* series instead.

# Use for
* Explaining why the scm_metrics series are flat at 0

# Watch out
* Not: chart any scm_metrics series. Why: no code updates them, they are always 0. Instead: scm_container_manager_metrics_num_container_reports_processed_successful and the report failure counters in scm_container.
* Prefer: For container report processing and container counts use scm_container.
* Prefer: For datanode capacity and usage use scm_node.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_metrics_container_report_key_count` | counter | count | - | Intended as a running total of the container report key count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:59 |
| `scm_metrics_container_report_read_bytes` | counter | bytes | - | Intended as a running total of the container report bytes read summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:60 |
| `scm_metrics_container_report_read_count` | counter | ops | - | Intended as a running total of the container report read count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:62 |
| `scm_metrics_container_report_size` | counter | bytes | - | Intended as a running total of the container report size summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:57 |
| `scm_metrics_container_report_used` | counter | bytes | - | Intended as a running total of the container report used bytes summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:58 |
| `scm_metrics_container_report_write_bytes` | counter | bytes | - | Intended as a running total of the container report bytes written summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:61 |
| `scm_metrics_container_report_write_count` | counter | ops | - | Intended as a running total of the container report write count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:63 |
| `scm_metrics_last_container_report_key_count` | gauge | count | - | Intended as the container report key count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:51 |
| `scm_metrics_last_container_report_read_bytes` | gauge | bytes | - | Intended as the container report bytes read from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:52 |
| `scm_metrics_last_container_report_read_count` | gauge | ops | - | Intended as the container report read count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:54 |
| `scm_metrics_last_container_report_size` | gauge | bytes | - | Intended as the container report size from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:49 |
| `scm_metrics_last_container_report_used` | gauge | bytes | - | Intended as the container report used bytes from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:50 |
| `scm_metrics_last_container_report_write_bytes` | gauge | bytes | - | Intended as the container report bytes written from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:53 |
| `scm_metrics_last_container_report_write_count` | gauge | ops | - | Intended as the container report write count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. | reviewed | SCMMetrics.java:55 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `scm_metrics_container_report_key_count` | Intended as a running total of the container report key count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_read_bytes` | Intended as a running total of the container report bytes read summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_read_count` | Intended as a running total of the container report read count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_size` | Intended as a running total of the container report size summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_used` | Intended as a running total of the container report used bytes summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_write_bytes` | Intended as a running total of the container report bytes written summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_container_report_write_count` | Intended as a running total of the container report write count summed over reports (incrContainerStat/decrContainerStat in SCMMetrics). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_key_count` | Intended as the container report key count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_read_bytes` | Intended as the container report bytes read from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_read_count` | Intended as the container report read count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_size` | Intended as the container report size from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_used` | Intended as the container report used bytes from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_write_bytes` | Intended as the container report bytes written from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |
| `scm_metrics_last_container_report_write_count` | Intended as the container report write count from the most recent report (setLastContainerStat). Not updated anywhere in the SCM main code (the incr/set methods have no callers), so expect constant 0. Do not chart. |

# See also
* [SCM container state and reports](scm_container.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group

# Sources

* [SCMMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/container/placement/metrics/SCMMetrics.java)
