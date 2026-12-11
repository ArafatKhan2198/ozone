---
type: Reference
title: Hadoop metric suffixes (num_ops, avg_time, percentiles)
description: What the suffixes of Hadoop MutableStat and MutableQuantiles series mean and how to chart them.
tags:
- rules
- hadoop
- latency
x-ozone-aliases:
- num_ops
- avg_time
- percentile
- i_min_time
- stdev_time
- quantiles
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
status: stable
sources:
- id: hadoop-metrics2
  resource: https://github.com/apache/hadoop/tree/rel/release-3.4.3/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/metrics2/lib
  title: Hadoop metrics2 lib (3.4.3)
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Suffixes

A Hadoop rate metric `foo` shows up in Prometheus as several series.

| Suffix | Type | Meaning |
|---|---|---|
| `num_ops` | counter | Total samples since start. Use rate() or increase(). |
| `i_num_ops` | gauge | Samples in the last publish interval that had samples. |
| `avg_time` | gauge | Mean of the last interval that had samples. Keeps its value while idle. Never rate() it; to combine nodes weight by the num_ops rate. |
| `i_min_time` | gauge | Minimum in the last interval that had samples. |
| `i_max_time` | gauge | Maximum in the last interval that had samples. |
| `min_time` | gauge | Minimum since start. Only exists for extended stats. |
| `max_time` | gauge | Maximum since start. Only exists for extended stats. |
| `stdev_time` | gauge | Standard deviation of the last interval. |
| `<interval>s<NN>th_percentile_<unit>` | gauge | NN-th percentile over a window of <interval> seconds. Per node. Never average across nodes. |
