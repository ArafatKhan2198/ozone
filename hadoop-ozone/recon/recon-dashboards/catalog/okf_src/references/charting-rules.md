---
type: Reference
title: Charting rules for Ozone metrics
description: Rules that keep Ozone Prometheus charts correct - HA sums, units, percentiles, averages, idle counters, metrics that never update.
tags: [rules, promql, ha, units]
x-ozone-aliases: [sum across nodes, HA, leader, percentile, avg_time, rate window, idle, flat counter, seconds, nanoseconds]
generated: { by: "claude-code/claude-sonnet-4-6", at: "2026-12-11T08:00:00Z" }
status: stable
---

# Counters, gauges and averages

* Use `rate()` or `increase()` only on counters (`kind: counter`). A gauge is charted as is, or with `avg_over_time` / `max_over_time`.
* Use a range of `[1m]` or more. Prometheus scrapes every 15 s, so a shorter range gives gaps.
* `*_avg_time` is already an average of the last interval that had samples. Chart it as is. Never `rate()` it. It keeps its last value while the service is idle, so a flat line does not mean activity.
* To combine `avg_time` across nodes, weight by the operation count: `sum(rate(x_num_ops[1m]) * x_avg_time) / sum(rate(x_num_ops[1m]))`. A plain `avg()` is wrong when nodes have different load.
* `*_num_ops` is a counter. Use `rate()` for operations per second.
* A "ratio" such as errors per request is `rate(errors) / rate(total)` computed after summing both. Never average per-node ratios.
* A subset metric (`subset_of`) is part of its parent. "Other" = parent minus subset, for example gRPC reads = `num_get_block - num_local_get_block`.
* Use `increase(x[$__range])` for "how many in the selected time range" and for shares over the range.

# Percentiles

* Percentile gauges (`..60s99th_percentile_..`) exist per node. Never `avg()` or `sum()` them across nodes. Chart one line per node, or `max by (instance)` for the worst node.

# Several nodes (HA)

* DataNode and S3 Gateway metrics are per node. Add `sum by (instance)` for a per-node chart and `sum` for the cluster.
* **OM write-path counters applied through Ratis** (create key, commit key, delete key, ...) are updated on **every** OM, because every OM applies each Ratis log entry. A `sum` across the three OMs triples the value. Use `max` across OMs, or the leader only.
* OM metrics updated only where the request arrives (RPC handlers, client request counters) are per OM. Sum across OMs is right for those.
* SCM and Recon values for container and node state are the same on every SCM (checked live: scm1, scm2, scm3 and Recon report the same numbers). Use one instance or `max`, not `sum`.
* Replication Manager, deleting services and lifecycle services run on the leader only (from the code, not yet tested live on a busy cluster). Use `max` and expect zeros on followers.

# Units

* Ratis and Dropwizard timers are exported in **seconds**, not nanoseconds.
* Hadoop `MutableRate` time metrics are in the unit named in the metric (`_ns`, `_ms`) or milliseconds by default. Read the entry's `unit`.
* Some metrics mix units on different code paths. The entry says so. Do not chart those without reading it.
* Grafana unit names: `ops`, `Bps`, `bytes`, `ns`, `us`, `ms`, `s`, `percent`, `percentunit`, `short`.
* A byte counter that counts GetBlock or PutBlock bytes counts the size of the metadata, not the data.

# Idle and dead metrics

* A flat counter on an idle cluster is not a broken chart. Say so in the panel description and still add the panel.
* A metric that nothing updates stays at 0 forever. Each group page lists them under **Never update**. Do not chart them.
* A metric that exists in Prometheus but has no data yet (never emitted since start) is not the same as zero. Check with a query before charting.
