---
type: Ozone Metric Group
title: Component version and finalization
description: Software version and apparent (finalized) version of each OM, SCM, DataNode and Recon, used to see rolling upgrade and finalization state.
tags:
- upgrade
- finalization
- version
- om
- scm
- datanode
x-ozone-group: component_version
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- component_version_manager_
x-ozone-aliases:
- software version
- apparent version
- finalize
- finalization
- rolling upgrade
- upgrade
- upgrade status
- pre-finalized
- version mismatch
- upgrade progress
x-ozone-metrics: 2
x-ozone-review:
  reviewed: 2
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: avg or sum of the version values
  why: they are serialized version numbers, not quantities
  instead: show per instance as a table or stat
x-ozone-prefer:
- For the release string and git revision use ozone_build.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: ComponentVersionManagerMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/upgrade/ComponentVersionManagerMetrics.java
  title: ComponentVersionManagerMetrics.java
---

# Overview

ComponentVersionManagerMetrics, registered by each service's component version manager. software_version is the version of the code the node runs, apparent_version the version currently finalized and in use, both as serialized integers. They are equal on a finalized node and the apparent version is lower after a software upgrade until finalization. Reported per node with component and instance labels.

# Use for
* Which nodes are not finalized after an upgrade
* Software version spread across nodes (rolling upgrade)
* Finalization progress per service

# Watch out
* Not: avg or sum of the version values. Why: they are serialized version numbers, not quantities. Instead: show per instance as a table or stat.
* Prefer: For the release string and git revision use ozone_build.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `component_version_manager_metrics_apparent_version` | gauge | other | - | Current apparent (finalized) version of the component, as the serialized integer form of its version. It rises when an upgrade is finalized. | Plot as is per node as a stat or table. A node whose apparent version is below the software version is not finalized. Do not rate() or average. | reviewed | ComponentVersionManagerMetrics.java:49-61 |
| `component_version_manager_metrics_software_version` | gauge | other | - | Version of the software the component is running, as the serialized integer form of its version. | Plot as is per node as a stat or table; differing values across nodes indicate a rolling upgrade. Do not rate() or average. | reviewed | ComponentVersionManagerMetrics.java:47-59 |

# Examples

* Software version per node (unit `short`)

```promql
max by (component, instance) (component_version_manager_metrics_software_version)
```

* Software minus apparent version per node (0 = finalized) (unit `short`)

```promql
component_version_manager_metrics_software_version - component_version_manager_metrics_apparent_version
```

# See also
* [Ozone build info](ozone_build.md) - related group
* [JVM heap, GC and threads per service](../topics/jvm-gc.md) - topic

# Sources

* [ComponentVersionManagerMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/ozone/upgrade/ComponentVersionManagerMetrics.java)
