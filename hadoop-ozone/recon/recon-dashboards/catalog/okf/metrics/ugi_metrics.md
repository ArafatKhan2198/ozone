---
type: Ozone Metric Group
title: Kerberos login and group lookup
description: Kerberos login success and failure counts, TGT renewal failures and user group lookup latency in each Ozone JVM, reported by every Ozone service.
tags:
- kerberos
- security
- login
- ugi
- all-services
x-ozone-group: ugi_metrics
x-ozone-services:
- datanode
- om
- recon
- s3g
- scm
x-ozone-prefixes:
- ugi_metrics_get_
- ugi_metrics_login_
- ugi_metrics_renewal_
x-ozone-aliases:
- Kerberos login
- login failure
- TGT renewal
- ticket renewal
- group lookup
- getGroups
- UGI
- keytab login
- secure cluster
- renewal failures
- Kerberos ticket
x-ozone-metrics: 5
x-ozone-review:
  reviewed: 4
  low_confidence: 0
  unresolved: 1
  never_update: 0
x-ozone-not:
- term: rate() on ugi_metrics_login_success_num_ops as login activity
  why: logins are rare (start-up and relogin), so rate() over short ranges is mostly empty
  instead: increase() over the dashboard range
x-ozone-prefer:
- For RPC authentication failures per connection use rpc (rpc_rpc_authentication_failures).
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: UserGroupInformation
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-common/src/main/java/org/apache/hadoop/security/UserGroupInformation.java
  title: UserGroupInformation.java
---

# Overview

UgiMetrics from hadoop-common, updated by UserGroupInformation on login and by Groups on user group lookups. Every Ozone service that logs in with a Kerberos keytab (OM, SCM, DataNode, S3 Gateway, Recon) exports the same names, so use the component label to pick one. Login success and failure are timed stats in ms. renewal_failures counts TGT renewal failures since the last successful login and resets to 0, while renewal_failures_total only grows until restart. On a non-secure cluster the login stats still exist (one successful login at start) and renewal failures stay 0.

# Use for
* Alert on Kerberos login failures per service
* Ticket renewal problems on a node
* Group lookup latency (for example slow LDAP or group mapping)
* Kerberos login rate over time

# Watch out
* Not: rate() on ugi_metrics_login_success_num_ops as login activity. Why: logins are rare (start-up and relogin), so rate() over short ranges is mostly empty. Instead: increase() over the dashboard range.
* Prefer: For RPC authentication failures per connection use rpc (rpc_rpc_authentication_failures).

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `ugi_metrics_get_groups` | rate | ms | avg_time, num_ops | Latency of group lookups for a user in Hadoop UGI, in milliseconds. Base of num_ops and avg_time series. | num_ops: rate()/increase(). avg_time: plot as is, never rate(); weight by num_ops rate across nodes. | unresolved | UserGroupInformation.java |
| `ugi_metrics_login_failure` | rate | ms | avg_time, num_ops | Failed Kerberos logins and their duration in ms (UserGroupInformation login(), recorded in finally when login throws). | num_ops: increase() and alert on any increase. avg_time: plot as is, never rate(). | reviewed | UserGroupInformation.java |
| `ugi_metrics_login_success` | rate | ms | avg_time, num_ops | Successful Kerberos logins and their duration in ms. | num_ops: increase(). avg_time: plot as is, never rate(). | reviewed | UserGroupInformation.java |
| `ugi_metrics_renewal_failures` | gauge | count | - | Kerberos TGT renewal failures since the last successful login. Reset to 0 on success. | Plot as is per node; non-zero and rising means ticket renewal is failing. | reviewed | UserGroupInformation.java |
| `ugi_metrics_renewal_failures_total` | counter | count | - | Kerberos TGT renewal failures since process start. | Use increase() for deltas; export type is gauge but value only grows (resets on restart). | reviewed | UserGroupInformation.java |

# Examples

* Kerberos login failures per service (unit `short`)

```promql
sum by (component) (increase(ugi_metrics_login_failure_num_ops[1h]))
```

* TGT renewal failures since start, per node (unit `short`)

```promql
max by (instance) (ugi_metrics_renewal_failures_total)
```

* Group lookup latency per OM (unit `ms`)

```promql
max by (instance) (ugi_metrics_get_groups_avg_time{component="om"})
```

# See also
* [Hadoop RPC server](rpc.md) - related group
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - related group
* [RPC and gRPC request load per service](../topics/rpc-server-clients.md) - topic

# Sources

* [UserGroupInformation.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-common/src/main/java/org/apache/hadoop/security/UserGroupInformation.java)
