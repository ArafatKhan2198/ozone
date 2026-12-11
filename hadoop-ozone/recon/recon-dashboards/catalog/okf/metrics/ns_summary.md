---
type: Ozone Metric Group
title: Recon namespace summary tree
description: Invalid-tree detections of the Recon NSSummary namespace tree used for disk usage and file size views. Reported by Recon only.
tags:
- recon
- namespace
- nssummary
- tree
x-ozone-group: ns_summary
x-ozone-services:
- recon
x-ozone-prefixes:
- ns_summary_metrics_
x-ozone-aliases:
- NSSummary
- namespace summary
- invalid tree
- invalid tree detection
- invalid reference
- namespace tree rebuild
- Recon namespace
- Recon tree
x-ozone-metrics: 2
x-ozone-review:
  reviewed: 2
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: last_invalid_tree_detection_millis as a duration
  why: it is an epoch timestamp in ms, 0 when none
  instead: time() - value / 1000 for age, only when value > 0
x-ozone-prefer:
- For Recon background task health and sync use recon_task and recon_sync.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: NSSummaryMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/NSSummaryMetrics.java
  title: NSSummaryMetrics.java
---

# Overview

NSSummaryMetrics is updated inside Recon when a namespace summary tree traversal finds an invalid reference. It holds a count since Recon start and the epoch time in milliseconds of the last detection (0 if none). Only Recon reports it.

# Use for
* Alert when the Recon namespace tree was found invalid
* Time of the last invalid tree detection

# Watch out
* Not: last_invalid_tree_detection_millis as a duration. Why: it is an epoch timestamp in ms, 0 when none. Instead: time() - value / 1000 for age, only when value > 0.
* Prefer: For Recon background task health and sync use recon_task and recon_sync.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ns_summary_metrics_invalid_tree_detection_count` | counter | count | - | Recon NSSummary tree traversals that found an invalid reference, since Recon start (incremented in recordInvalidTreeDetection). | increase() over a window; non-zero means the namespace summary tree may need a rebuild. | reviewed | NSSummaryMetrics.java:69 |
| `ns_summary_metrics_last_invalid_tree_detection_millis` | gauge | ms | - | Epoch time in milliseconds of the most recent traversal that detected an invalid reference (max of detection times). 0 if none since start. | Plot as is, or time() - value/1000 for age; not a duration. | reviewed | NSSummaryMetrics.java:86 |

# Examples

* Invalid tree detections in the last day (unit `short`)

```promql
increase(ns_summary_metrics_invalid_tree_detection_count[1d])
```

* Time of the last invalid tree detection (0 if none) (unit `dateTimeAsIso`)

```promql
max(ns_summary_metrics_last_invalid_tree_detection_millis)
```

# See also
* [Recon task processing](recon_task.md) - related group
* [Recon OM sync](recon_sync.md) - related group
* [Recon tasks and sync lag](../topics/recon-tasks-sync.md) - topic

# Sources

* [NSSummaryMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/metrics/NSSummaryMetrics.java)
