---
type: Ozone Monitoring Topic
title: SCM pipelines
description: Pipeline creation, destruction and failures, creation latency and blocks allocated per pipeline, reported by SCM (Recon also exports the counters).
tags:
- scm
- pipeline
- ratis
- creation
- failures
x-ozone-aliases:
- pipelines
- pipeline created
- pipeline destroyed
- pipeline creation failed
- pipeline churn
- no pipeline available
- Ratis pipeline
- healthy pipelines
- slow pipeline creation
x-ozone-groups:
  primary:
  - scm_pipeline
  secondary:
  - scm_node
  - safe_mode
  - ratis_server
x-ozone-not:
- term: sum of scm_pipeline_metrics_* counters without a component filter
  why: Recon also exports these series, so an unfiltered total counts them twice
  instead: filter {component="scm"}
- term: scm_pipeline_metrics_num_pipeline_report_processed and _processing_failed
  why: nothing in SCM updates them
  instead: do not chart them
- term: rate() of scm_pipeline_metrics_pipeline_creation_latency_ns_avg_time
  why: it is an average, not a counter
  instead: plot as is per SCM
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
---

# Questions this answers
* How many pipelines were created and destroyed recently?
* Are pipeline creations, closes or destroys failing?
* How long does it take to create a pipeline?
* Are blocks spread evenly across pipelines?
* How many healthy pipelines does SCM have compared with the safe mode requirement?

# Key metrics
| You want | Metric | Group | How to chart |
|---|---|---|---|
| Created, destroyed | `scm_pipeline_metrics_num_pipeline_created`, `_num_pipeline_destroyed`, `_num_pipeline_allocated` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | `sum(increase(...{component="scm"}[1h]))` |
| Failures | `scm_pipeline_metrics_num_pipeline_creation_failed`, `_num_pipeline_close_failed`, `_num_pipeline_destroy_failed` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | `sum(increase(...{component="scm"}[1h]))` |
| Creation latency | `scm_pipeline_metrics_pipeline_creation_latency_ns_avg_time`, `_num_ops` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | `max by (instance)`, `ns` |
| Blocks per pipeline | `scm_pipeline_metrics_num_blocks_allocated_ratis_ratis_three_<uuid>` | [SCM pipeline lifecycle](../metrics/scm_pipeline.md) | name per pipeline, series come and go; use a regex on the name |
| Healthy pipelines now | `safe_mode_metrics_current_healthy_pipelines_count`, `_num_healthy_pipelines_threshold` | [SCM safe mode progress](../metrics/safe_mode.md) | `max by (instance)` |
| Datanodes available for pipelines | `scm_node_manager_in_service_healthy_nodes` | [SCM datanode states and capacity](../metrics/scm_node.md) | `max` |
| SCM Raft health | `ratis_server_clientWriteRequest_count`, `ratis_server_numFailedClientWriteOnServer` | [Ratis server requests](../metrics/ratis_server.md) | `{component="scm"}`, per instance |

# Panels to build
* Pipelines created, destroyed per hour (timeseries, `short`).
* Pipeline failures per hour (stat, `short`).
* Pipeline creation latency per SCM (timeseries, `ns`).
* Healthy pipelines against threshold (timeseries, `short`).

# Examples
* Pipelines created per hour
```promql
sum(increase(scm_pipeline_metrics_num_pipeline_created{component="scm"}[1h]))
```
* Pipelines destroyed per hour
```promql
sum(increase(scm_pipeline_metrics_num_pipeline_destroyed{component="scm"}[1h]))
```
* Pipeline creation failures per hour
```promql
sum(increase(scm_pipeline_metrics_num_pipeline_creation_failed{component="scm"}[1h]))
```
* Pipeline creation latency per SCM
```promql
max by (instance) (scm_pipeline_metrics_pipeline_creation_latency_ns_avg_time{component="scm"})
```
* Healthy pipelines per SCM
```promql
max by (instance) (safe_mode_metrics_current_healthy_pipelines_count)
```
* SCM Raft write requests per second
```promql
sum by (instance) (rate(ratis_server_clientWriteRequest_count{component="scm"}[1m]))
```

# Watch out
* Pipelines are created on the SCM leader, so after a leader change the counts are split between SCMs; a sum over `component="scm"` is the total.
* `avg_time` keeps its last value while idle; flat does not mean activity.
* Per-pipeline block counters disappear when a pipeline closes.

# See also
* [SCM safe mode](scm-safe-mode.md) - pipeline rules at startup
* [SCM datanode health and decommission](scm-node-health-decommission.md) - nodes drain their pipelines
