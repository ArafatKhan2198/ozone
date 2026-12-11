---
type: Ozone Metric Group
title: Ozone build info
description: One info series per service instance with its release version and git revision as labels, reported by every Ozone service; used to show running versions.
tags:
- version
- build
- revision
- info
- all-services
x-ozone-group: ozone_build
x-ozone-services:
- datanode
- om
- recon
- s3g
- scm
x-ozone-prefixes:
- ozone_build_info
x-ozone-aliases:
- Ozone version
- build version
- git revision
- commit hash
- release version
- running version
- version table
- mixed versions
- build info
x-ozone-metrics: 1
x-ozone-review:
  reviewed: 1
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum or rate of ozone_build_info
  why: the value is always 1
  instead: count by (version) or group by (component, instance, version, revision)
x-ozone-prefer:
- For finalization state use component_version.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: BuildInfoMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/http/BuildInfoMetrics.java
  title: BuildInfoMetrics.java
---

# Overview

BuildInfoMetrics, registered by BaseHttpServer for each service. ozone_build_info is always 1 and carries the build identity in the labels version and revision, next to component, instance and hostname. Use it as an info series: group by or join on its labels, never chart its value.

# Use for
* Table of running Ozone versions per instance
* Detect mixed versions in a cluster (rolling upgrade)
* Number of distinct revisions per service

# Watch out
* Not: sum or rate of ozone_build_info. Why: the value is always 1. Instead: count by (version) or group by (component, instance, version, revision).
* Prefer: For finalization state use component_version.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ozone_build_info` | gauge | other | - | Always 1. Build identity is carried in labels: component, version, revision (BuildInfoMetrics.getMetrics). Created by BaseHttpServer for each service. | Use for joins/info panels (label_replace, group by version); never sum or rate. Count of distinct versions shows rolling upgrade state. | reviewed | BuildInfoMetrics.java:98 |

# Examples

* Instances per version and service (unit `short`)

```promql
count by (component, version) (ozone_build_info)
```

* Distinct versions in the cluster (unit `short`)

```promql
count(count by (version) (ozone_build_info))
```

# See also
* [Component version and finalization](component_version.md) - related group
* [JVM heap, GC and threads per service](../topics/jvm-gc.md) - topic

# Sources

* [BuildInfoMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/http/BuildInfoMetrics.java)
