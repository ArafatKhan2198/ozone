---
type: Ozone Metric Group
title: Bucket quota and usage
description: Per-bucket used bytes, snapshot bytes, namespace counts and quotas as seen by the OM, for capacity and quota dashboards. One series per volume and bucket.
tags:
- om
- bucket
- quota
- capacity
- usage
x-ozone-group: bucket_utilization
x-ozone-services:
- om
x-ozone-prefixes:
- bucket_utilization_metrics_
x-ozone-aliases:
- bucket usage
- bucket quota
- bucket size
- quota remaining
- used bytes per bucket
- capacity per bucket
- keys per bucket
- bucket full
- top buckets
- volume bucket usage
x-ozone-metrics: 6
x-ozone-review:
  reviewed: 6
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: quota_bytes, quota_namespace or available_bytes of -1 as a value
  why: -1 means no quota is set
  instead: filter with > 0 before ratios, ranking or alerts
- term: sum across OMs
  why: each OM reports the same bucket state, so a sum multiplies it
  instead: max by (volumename, bucketname)
- term: used_bytes / quota_bytes without matching labels
  why: ratio needs the same volume and bucket on both sides
  instead: divide using on(volumename, bucketname) and instance
x-ozone-prefer:
- For Ozone volume quota and bucket count use volume_utilization; for DataNode disk space use volume_info or datanode_storage. This group is OM bucket-level.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: BucketUtilizationMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/BucketUtilizationMetrics.java
  title: BucketUtilizationMetrics.java
---

# Overview

BucketUtilizationMetrics on the OM exposes values read from each bucket's OmBucketInfo at scrape time: used bytes, snapshot used bytes, used namespace, quota bytes, quota namespace and available bytes. The labels volumename and bucketname identify the bucket. Every OM in an HA cluster reports the same value for a bucket, so use one instance or max, not sum.

# Use for
* Largest buckets by used bytes or key count
* Bucket quota fill ratio and remaining quota
* Space held only by snapshots per bucket
* Buckets close to their namespace quota

# Watch out
* Not: quota_bytes, quota_namespace or available_bytes of -1 as a value. Why: -1 means no quota is set. Instead: filter with > 0 before ratios, ranking or alerts.
* Not: sum across OMs. Why: each OM reports the same bucket state, so a sum multiplies it. Instead: max by (volumename, bucketname).
* Not: used_bytes / quota_bytes without matching labels. Why: ratio needs the same volume and bucket on both sides. Instead: divide using on(volumename, bucketname) and instance.
* Prefer: For Ozone volume quota and bucket count use volume_utilization; for DataNode disk space use volume_info or datanode_storage. This group is OM bucket-level.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `bucket_utilization_metrics_bucket_available_bytes` | gauge | bytes | - | Quota bytes still free in the bucket: max(quota - total bucket space, 0), or -1 when no byte quota is set. One series per bucket; tags are the volume name and bucket name. | Plot as is per bucket. Filter out -1 (no quota) before ranking or alerting. Do not rate(). | reviewed | BucketUtilizationMetrics.java:67-92 |
| `bucket_utilization_metrics_bucket_quota_bytes` | gauge | bytes | - | Bucket quota in bytes as stored in the bucket info; -1 means no quota. One series per bucket; tags are the volume name and bucket name. | Plot as is per bucket; exclude -1. Used/quota ratio needs both series with the same volume and bucket labels. | reviewed | BucketUtilizationMetrics.java:90 |
| `bucket_utilization_metrics_bucket_quota_namespace` | gauge | count | - | Bucket quota on the number of keys and directories (namespace) as stored in the bucket info; -1 means no quota. One series per bucket. | Plot as is per bucket; exclude -1. Used/quota ratio needs both series with the same volume and bucket labels. | reviewed | BucketUtilizationMetrics.java:91 |
| `bucket_utilization_metrics_bucket_snapshot_used_bytes` | gauge | bytes | - | Bytes in the bucket held only by snapshots, from bucket info getSnapshotUsedBytes. One series per bucket. | Plot as is per bucket. Do not rate(). | reviewed | BucketUtilizationMetrics.java:89 |
| `bucket_utilization_metrics_bucket_used_bytes` | gauge | bytes | - | Bytes used by the bucket in the active namespace, from bucket info getUsedBytes. One series per bucket. | Plot as is per bucket. Use topk() when there are many buckets. Do not rate(). | reviewed | BucketUtilizationMetrics.java:88 |
| `bucket_utilization_metrics_bucket_used_namespace` | gauge | count | - | Number of keys and directories in the bucket, from bucket info getUsedNamespace. One series per bucket. | Plot as is per bucket. Use topk() when there are many buckets. Do not rate(). | reviewed | BucketUtilizationMetrics.java:92 |

# Examples

* Top 10 buckets by used bytes (unit `bytes`)

```promql
topk(10, max by (volumename, bucketname) (bucket_utilization_metrics_bucket_used_bytes))
```

* Buckets with no quota set (unit `short`)

```promql
count(max by (volumename, bucketname) (bucket_utilization_metrics_bucket_quota_bytes) == -1)
```

* Snapshot-held bytes per bucket (unit `bytes`)

```promql
max by (volumename, bucketname) (bucket_utilization_metrics_bucket_snapshot_used_bytes)
```

* Keys and directories per bucket (unit `short`)

```promql
max by (volumename, bucketname) (bucket_utilization_metrics_bucket_used_namespace)
```

# See also
* [Ozone volume quota and namespace](volume_utilization.md) - related group
* [DataNode volume space and limits](volume_info.md) - related group
* [OM snapshot disk and defrag](om_snapshot.md) - related group
* [OM request counters](om_metrics.md) - related group
* [OM request rates and latency](../topics/om-request-rates-latency.md) - topic

# Sources

* [BucketUtilizationMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/BucketUtilizationMetrics.java)
