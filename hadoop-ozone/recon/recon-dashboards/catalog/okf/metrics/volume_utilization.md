---
type: Ozone Metric Group
title: Ozone volume quota and namespace
description: Space quota, namespace quota and bucket count per Ozone volume (the namespace entity, not a disk), published by the Ozone Manager.
tags:
- om
- volume
- quota
- namespace
- capacity
x-ozone-group: volume_utilization
x-ozone-services:
- om
x-ozone-prefixes:
- volume_utilization_metrics_
x-ozone-aliases:
- volume quota
- space quota
- namespace quota
- bucket count per volume
- quota usage
- quota exceeded
- s3v
- volume bucket limit
- ozone volume usage
x-ozone-metrics: 3
x-ozone-review:
  reviewed: 3
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum across OMs
  why: each OM reports the same volume values
  instead: max by (volumename)
- term: ratio with a quota of -1
  why: -1 means no quota is set
  instead: filter the quota with > 0 before dividing
- term: volume_utilization as disk usage of DataNode volumes
  why: it describes Ozone volumes, a namespace entity
  instead: volume_info or datanode_storage for disk space
x-ozone-prefer:
- For bucket-level usage and quota use bucket_utilization; for DataNode disk space use volume_info or datanode_storage.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: VolumeUtilizationMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/VolumeUtilizationMetrics.java
  title: VolumeUtilizationMetrics.java
- id: VolumeUtilizationMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/VolumeUtilizationMetrics.java
  title: VolumeUtilizationMetrics.java
---

# Overview

Published by the OM for each Ozone volume (tag volumename) from the volume's quotaInBytes, quotaInNamespace and usedNamespace; one series per volume on each OM. Quotas are -1 when not set. The used figure here is the number of buckets in the volume (usedNamespace), not bytes; used bytes per volume are not in this group. Despite the name, this group has nothing to do with DataNode disks.

# Use for
* Bucket count versus namespace quota per Ozone volume (divide only where the quota is above 0)
* Which Ozone volumes have a space or namespace quota set

# Watch out
* Not: sum across OMs. Why: each OM reports the same volume values. Instead: max by (volumename).
* Not: ratio with a quota of -1. Why: -1 means no quota is set. Instead: filter the quota with > 0 before dividing.
* Not: volume_utilization as disk usage of DataNode volumes. Why: it describes Ozone volumes, a namespace entity. Instead: volume_info or datanode_storage for disk space.
* Prefer: For bucket-level usage and quota use bucket_utilization; for DataNode disk space use volume_info or datanode_storage.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `volume_utilization_metrics_volume_quota_bytes` | gauge | bytes | - | Space quota of an Ozone volume in bytes, -1 if no quota is set. Volume is given by the volumeName tag; one series per volume, published by OM. | Plot as is; filter out -1 before computing ratios. Use one OM (leader), do not sum across OMs. | reviewed | VolumeUtilizationMetrics.java:81 |
| `volume_utilization_metrics_volume_quota_namespace` | gauge | count | - | Namespace quota of an Ozone volume (max number of buckets), -1 if not set. Per volumeName tag. | Plot as is; filter out -1 before ratio with used_namespace. Do not sum across OMs. | reviewed | VolumeUtilizationMetrics.java:81 |
| `volume_utilization_metrics_volume_used_namespace` | gauge | count | - | Current number of buckets used in the Ozone volume (usedNamespace). Per volumeName tag. | Plot as is; divide by quota_namespace when quota is not -1. Do not sum across OMs. | reviewed | VolumeUtilizationMetrics.java:81 |

# Examples

* Buckets per Ozone volume (unit `short`)

```promql
max by (volumename) (volume_utilization_metrics_volume_used_namespace)
```

* Space quota per Ozone volume (-1 means none) (unit `bytes`)

```promql
max by (volumename) (volume_utilization_metrics_volume_quota_bytes)
```

* Namespace quota per Ozone volume (-1 means none) (unit `short`)

```promql
max by (volumename) (volume_utilization_metrics_volume_quota_namespace)
```

# See also
* [Bucket quota and usage](bucket_utilization.md) - related group
* [OM double buffer and Recon sync](ozone_manager.md) - related group
* [DataNode volume space and limits](volume_info.md) - related group
* [DataNode volumes and disks](../topics/datanode-volumes-disks.md) - topic

# Sources

* [VolumeUtilizationMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/VolumeUtilizationMetrics.java)
* [VolumeUtilizationMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/VolumeUtilizationMetrics.java)
