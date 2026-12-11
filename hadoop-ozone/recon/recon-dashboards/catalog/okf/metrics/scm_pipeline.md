---
type: Ozone Metric Group
title: SCM pipeline lifecycle
description: Pipeline create, destroy and failure counters, creation latency and per-pipeline block allocation counts, reported by SCM.
tags:
- scm
- pipeline
- ratis
- allocation
- latency
x-ozone-group: scm_pipeline
x-ozone-services:
- recon
- scm
x-ozone-prefixes:
- scm_pipeline_metrics_
x-ozone-aliases:
- pipeline created
- pipeline destroyed
- pipeline creation failed
- pipeline close
- blocks allocated per pipeline
- Ratis THREE
- Ratis ONE
- pipeline churn
- pipeline creation latency
- SCMPipelineMetrics
x-ozone-metrics: 12
x-ozone-review:
  reviewed: 12
  low_confidence: 0
  unresolved: 0
  never_update: 2
x-ozone-not:
- term: num_pipeline_report_processed and num_pipeline_report_processing_failed
  why: nothing in SCM updates them
  instead: do not chart them
- term: rate() of pipeline_creation_latency_ns_avg_time
  why: it is an average of the last interval, not a counter
  instead: use it as is, or weight by rate(num_ops)
x-ozone-prefer:
- For datanodes and container states use scm_node and scm_container.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SCMPipelineMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/pipeline/SCMPipelineMetrics.java
  title: SCMPipelineMetrics.java
---

# Overview

SCMPipelineMetrics, updated by the SCM pipeline manager, counts pipelines created, allocated into the state manager,
destroyed and the failures of each step, and times pipeline creation. It also registers one counter per Ratis pipeline
that counts blocks allocated from it (the pipeline ID is part of the name), and removes it when the pipeline goes away.
Pipeline creation runs on the SCM leader, so after a leader change the counts are split between SCMs.

# Use for
* Pipeline creation and destruction rate
* Pipeline creation, close and destroy failures
* Average pipeline creation time
* Blocks allocated per pipeline to see allocation skew

# Watch out
* Not: num_pipeline_report_processed and num_pipeline_report_processing_failed. Why: nothing in SCM updates them. Instead: do not chart them.
* Not: rate() of pipeline_creation_latency_ns_avg_time. Why: it is an average of the last interval, not a counter. Instead: use it as is, or weight by rate(num_ops).
* Prefer: For datanodes and container states use scm_node and scm_container.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_pipeline_metrics_num_blocks_allocated_ratis_ratis_one_<uuid>` | counter | count | - | Blocks allocated from one Ratis pipeline with replication ONE; <uuid> is the pipeline ID. The series exists only while the pipeline exists (removed with it). Name built at run time per pipeline. | rate() or increase() per pipeline; sum() for per-replication totals. Series disappear when pipelines close, so expect churn. | reviewed | SCMPipelineMetrics.java:112 |
| `scm_pipeline_metrics_num_blocks_allocated_ratis_ratis_three_<uuid>` | counter | count | - | Blocks allocated from one Ratis pipeline with replication THREE; <uuid> is the pipeline ID. The series exists only while the pipeline exists (removed with it). Name built at run time per pipeline. | rate() or increase() per pipeline; sum() for per-replication totals. Series disappear when pipelines close, so expect churn. | reviewed | SCMPipelineMetrics.java:112 |
| `scm_pipeline_metrics_num_pipeline_allocated` | counter | count | - | Pipelines newly added to the pipeline state manager (successful allocations only; failures are not counted here). | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:139 |
| `scm_pipeline_metrics_num_pipeline_close_failed` | counter | count | - | Pipeline closes that failed, excluding SCM_NOT_LEADER errors on followers. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:174 |
| `scm_pipeline_metrics_num_pipeline_contain_same_datanodes` | counter | count | - | Created pipelines whose datanode set equals an existing pipeline's. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:195 |
| `scm_pipeline_metrics_num_pipeline_created` | counter | count | - | Pipelines created successfully. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:146 |
| `scm_pipeline_metrics_num_pipeline_creation_failed` | counter | count | - | Pipeline creations that failed. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:153 |
| `scm_pipeline_metrics_num_pipeline_destroy_failed` | counter | count | - | Pipeline destroys that failed. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:167 |
| `scm_pipeline_metrics_num_pipeline_destroyed` | counter | count | - | Pipelines destroyed successfully. | Counter since start. Use rate() or increase(). | reviewed | SCMPipelineMetrics.java:160 |
| `scm_pipeline_metrics_num_pipeline_report_processed` | counter | count | - | Intended to count pipeline reports processed successfully. incNumPipelineReportProcessed has no callers, so expect constant 0. | Not updated anywhere in SCM main code, so expect constant 0. Do not chart. | reviewed | SCMPipelineMetrics.java:181 |
| `scm_pipeline_metrics_num_pipeline_report_processing_failed` | counter | count | - | Intended to count pipeline reports that failed to process. incNumPipelineReportProcessingFailed has no callers, so expect constant 0. | Not updated anywhere in SCM main code, so expect constant 0. Do not chart. | reviewed | SCMPipelineMetrics.java:188 |
| `scm_pipeline_metrics_pipeline_creation_latency_ns` | rate | ns | avg_time, num_ops | Time to create a pipeline, in ns, one sample per creation. | Weight avg_time by rate(num_ops); never rate() avg_time. | reviewed | SCMPipelineMetrics.java:200 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `scm_pipeline_metrics_num_pipeline_report_processed` | Intended to count pipeline reports processed successfully. incNumPipelineReportProcessed has no callers, so expect constant 0. |
| `scm_pipeline_metrics_num_pipeline_report_processing_failed` | Intended to count pipeline reports that failed to process. incNumPipelineReportProcessingFailed has no callers, so expect constant 0. |

# Examples

* Pipelines created per hour (unit `short`)

```promql
sum(increase(scm_pipeline_metrics_num_pipeline_created{component="scm"}[1h]))
```

* Pipeline creation failures per hour (unit `short`)

```promql
sum(increase(scm_pipeline_metrics_num_pipeline_creation_failed{component="scm"}[1h]))
```

* Pipeline creation latency per SCM (unit `ns`)

```promql
max by (instance) (scm_pipeline_metrics_pipeline_creation_latency_ns_avg_time{component="scm"})
```

# See also
* [SCM container state and reports](scm_container.md) - related group
* [SCM datanode states and capacity](scm_node.md) - related group
* [SCM block deletion and block RPC](scm_block.md) - related group
* [SCM safe mode progress](safe_mode.md) - related group
* [SCM containers and Replication Manager](../topics/scm-containers-replication-manager.md) - topic
* [SCM pipelines](../topics/scm-pipelines.md) - topic
* [SCM safe mode](../topics/scm-safe-mode.md) - topic

# Sources

* [SCMPipelineMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/pipeline/SCMPipelineMetrics.java)
