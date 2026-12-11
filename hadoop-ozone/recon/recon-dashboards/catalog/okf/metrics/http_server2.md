---
type: Ozone Metric Group
title: HTTP server thread pool
description: Jetty thread pool size, idle threads and queued tasks of each service web server (UI, JMX, REST, S3 endpoint), reported by OM, SCM, DataNode, S3 Gateway and Recon.
tags:
- http
- jetty
- threads
- saturation
- all-services
x-ozone-group: http_server2
x-ozone-services:
- datanode
- om
- recon
- s3g
- scm
x-ozone-prefixes:
- http_server2_metrics_
x-ozone-aliases:
- Jetty threads
- HTTP thread pool
- web server threads
- HTTP saturation
- queued requests
- idle threads
- HTTP queue
- REST threads
- UI server
- HttpServer2
x-ozone-metrics: 4
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: rate() on any http_server2_* metric
  why: all four are gauges
  instead: chart as is, per instance
- term: sum across services without grouping
  why: every service has its own pool, one per server_name
  instead: group by component, instance or server_name
x-ozone-prefer:
- For JVM thread states use jvm_metrics; this group is the Jetty pool only.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: HttpServer2Metrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/http/HttpServer2Metrics.java
  title: HttpServer2Metrics.java
---

# Overview

HttpServer2Metrics, registered by HttpServer2 for the Jetty QueuedThreadPool of each embedded web server. Every Ozone service with a web endpoint exports the same names, with a server_name label that tells which server it is (for example hddsDatanode) and component and instance labels. All metrics are gauges read at publish time. thread_count is the current pool size, not the busy threads: busy = thread_count - idle_thread_count, and the pool grows up to max_thread_count. A thread_queue_waiting_task_count above 0 for a sustained time means HTTP requests are waiting for a free thread.

# Use for
* HTTP thread pool saturation per service
* Queued HTTP requests per service
* Idle versus maximum threads of a web server

# Watch out
* Not: rate() on any http_server2_* metric. Why: all four are gauges. Instead: chart as is, per instance.
* Not: sum across services without grouping. Why: every service has its own pool, one per server_name. Instead: group by component, instance or server_name.
* Prefer: For JVM thread states use jvm_metrics; this group is the Jetty pool only.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `http_server2_metrics_http_server_idle_thread_count` | gauge | count | - | Gauge: idle threads in the Jetty thread pool of this HTTP server that are not reserved. One series per HTTP server, tagged by server name (e.g. OM, SCM, Recon, datanode UI). | Plot as is per server instance; use max across nodes for saturation. Compare thread_count with max_thread_count. Never rate(). | reviewed | HttpServer2Metrics.java:72 |
| `http_server2_metrics_http_server_max_thread_count` | gauge | count | - | Gauge: configured maximum threads of the Jetty thread pool of this HTTP server. One series per HTTP server, tagged by server name (e.g. OM, SCM, Recon, datanode UI). | Plot as is per server instance; use max across nodes for saturation. Compare thread_count with max_thread_count. Never rate(). | reviewed | HttpServer2Metrics.java:74 |
| `http_server2_metrics_http_server_thread_count` | gauge | count | - | Gauge: current number of threads in the Jetty thread pool of this HTTP server. One series per HTTP server, tagged by server name (e.g. OM, SCM, Recon, datanode UI). | Plot as is per server instance; use max across nodes for saturation. Compare thread_count with max_thread_count. Never rate(). | reviewed | HttpServer2Metrics.java:70 |
| `http_server2_metrics_http_server_thread_queue_waiting_task_count` | gauge | count | - | Gauge: jobs queued in the Jetty thread pool waiting for a free thread. Sustained values above 0 mean HTTP requests are waiting. One series per HTTP server, tagged by server name (e.g. OM, SCM, Recon, datanode UI). | Plot as is per server instance; use max across nodes for saturation. Compare thread_count with max_thread_count. Never rate(). | reviewed | HttpServer2Metrics.java:76 |

# Examples

* Jetty pool size (current threads) per instance (unit `short`)

```promql
max by (instance) (http_server2_metrics_http_server_thread_count)
```

* Queued HTTP tasks by component (unit `short`)

```promql
max by (component) (http_server2_metrics_http_server_thread_queue_waiting_task_count)
```

* Busy threads as a fraction of max, S3 Gateway (unit `percentunit`)

```promql
(http_server2_metrics_http_server_thread_count{component="s3g"} - http_server2_metrics_http_server_idle_thread_count{component="s3g"}) / http_server2_metrics_http_server_max_thread_count{component="s3g"}
```

# See also
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [Netty direct memory](netty_metrics.md) - related group
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic

# Sources

* [HttpServer2Metrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/server/http/HttpServer2Metrics.java)
