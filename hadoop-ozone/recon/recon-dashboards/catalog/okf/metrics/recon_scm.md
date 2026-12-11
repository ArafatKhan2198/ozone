---
type: Ozone Metric Group
title: Recon SCM container sync
description: Status, duration and container count drift of the sync that copies container state from SCM into Recon, per container state (open, closed, quasi-closed, deleted); reported by Recon.
tags:
- recon
- scm
- container
- sync
- drift
x-ozone-group: recon_scm
x-ozone-services:
- recon
x-ozone-prefixes:
- recon_scm_container_
x-ozone-aliases:
- Recon SCM sync
- container sync
- container drift
- Recon missing containers
- SCM Recon mismatch
- container count drift
- sync status
- container sync duration
- Recon behind SCM
- Recon container count
x-ozone-metrics: 10
x-ozone-review:
  reviewed: 10
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on the duration or drift gauges
  why: they are last-pass gauges, not counters
  instead: plot as is, or max_over_time to find slow passes
- term: status 0 as idle
  why: 0 is only the value before the first sync; it is never set again
  instead: treat 2 as healthy and 3 as failed
x-ozone-prefer:
- For container and pipeline state inside SCM itself use scm_container and scm_pipeline.
- For the Recon container health task's success, failure and duration use container_health.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ReconScmContainerSyncMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconScmContainerSyncMetrics.java
  title: ReconScmContainerSyncMetrics.java
---

# Overview

ReconScmContainerSyncMetrics is updated by ReconStorageContainerManagerFacade (whole sync status and duration) and ReconStorageContainerSyncHelper (per state passes). The status gauge has one value per sync (0 initial, 1 in progress, 2 last succeeded, 3 last failed). For each of OPEN, CLOSED, QUASI_CLOSED and DELETED there is a drift gauge, SCM count minus Recon count read at the start of the last pass, and a duration gauge of the last pass. All values are gauges that keep their last value until the next pass. Recon is a single instance.

# Use for
* Is the container sync healthy (status timeline)
* Containers SCM has that Recon is missing, per state
* Slow sync passes, total and per container state

# Watch out
* Not: rate() on the duration or drift gauges. Why: they are last-pass gauges, not counters. Instead: plot as is, or max_over_time to find slow passes.
* Not: status 0 as idle. Why: 0 is only the value before the first sync; it is never set again. Instead: treat 2 as healthy and 3 as failed.
* Prefer: For container and pipeline state inside SCM itself use scm_container and scm_pipeline.
* Prefer: For the Recon container health task's success, failure and duration use container_health.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `recon_scm_container_sync_metrics_closed_container_count_drift` | gauge | count | - | Container count drift for CLOSED containers: SCM count minus Recon count, read at the start of the last CLOSED sync pass once the SCM count call succeeded (set even if the pass later fails). Positive means Recon is missing containers. Keeps its value until the next pass. | Plot as is on the Recon instance. Alert when it stays non-zero across several sync passes. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_closed_container_sync_duration_ms` | gauge | ms | - | Time in milliseconds taken by the last CLOSED container sync pass in Recon, including a failed pass. Keeps its value until the next pass. | Plot as is. Use max over time to find slow passes. Do not rate() it. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_deleted_container_count_drift` | gauge | count | - | Container count drift for DELETED containers: SCM count minus Recon count, read at the start of the last DELETED sync pass once the SCM count call succeeded (set even if the pass later fails). Positive means Recon is missing containers. Keeps its value until the next pass. | Plot as is on the Recon instance. Alert when it stays non-zero across several sync passes. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_deleted_container_sync_duration_ms` | gauge | ms | - | Time in milliseconds taken by the last DELETED container sync pass in Recon, including a failed pass. Keeps its value until the next pass. | Plot as is. Use max over time to find slow passes. Do not rate() it. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_open_container_count_drift` | gauge | count | - | Container count drift for OPEN containers: SCM count minus Recon count, read at the start of the last OPEN sync pass once the SCM count call succeeded (set even if the pass later fails). Positive means Recon is missing containers. Keeps its value until the next pass. | Plot as is on the Recon instance. Alert when it stays non-zero across several sync passes. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_open_container_sync_duration_ms` | gauge | ms | - | Time in milliseconds taken by the last OPEN container sync pass in Recon, including a failed pass. Keeps its value until the next pass. | Plot as is. Use max over time to find slow passes. Do not rate() it. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_quasi_closed_container_count_drift` | gauge | count | - | Container count drift for QUASI_CLOSED containers: SCM count minus Recon count, read at the start of the last QUASI_CLOSED sync pass once the SCM count call succeeded (set even if the pass later fails). Positive means Recon is missing containers. Keeps its value until the next pass. | Plot as is on the Recon instance. Alert when it stays non-zero across several sync passes. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_quasi_closed_container_sync_duration_ms` | gauge | ms | - | Time in milliseconds taken by the last QUASI_CLOSED container sync pass in Recon, including a failed pass. Keeps its value until the next pass. | Plot as is. Use max over time to find slow passes. Do not rate() it. | reviewed | ReconScmContainerSyncMetrics.java:153 |
| `recon_scm_container_sync_metrics_scm_container_sync_duration_ms` | gauge | ms | - | Time in milliseconds taken by the last whole SCM container sync in Recon, including a failed one. Set in a finally block. | Plot as is. Do not rate() it. | reviewed | ReconScmContainerSyncMetrics.java:65 |
| `recon_scm_container_sync_metrics_scm_container_sync_status` | gauge | state | - | State of the SCM container sync in Recon: 0=initial (before any sync), 1=in progress, 2=last sync succeeded, 3=last sync failed. It is never set back to 0 after the first sync. | Plot as a state timeline. Alert when it is 3 for a long time. Do not average. | reviewed | ReconScmContainerSyncMetrics.java:57 |

# Examples

* SCM container sync status (unit `short`)

```promql
max(recon_scm_container_sync_metrics_scm_container_sync_status)
```

* Container count drift per state (unit `short`)

```promql
{__name__=~"recon_scm_container_sync_metrics_.*_container_count_drift"}
```

* Last container sync duration (unit `ms`)

```promql
max(recon_scm_container_sync_metrics_scm_container_sync_duration_ms)
```

# See also
* [Recon task processing](recon_task.md) - related group
* [SCM container state and reports](scm_container.md) - related group
* [Recon container health task](container_health.md) - related group
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic

# Sources

* [ReconScmContainerSyncMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/ReconScmContainerSyncMetrics.java)
