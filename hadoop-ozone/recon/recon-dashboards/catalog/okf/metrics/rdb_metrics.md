---
type: Ozone Metric Group
title: RocksDB access counters
description: Point-read counters and WAL delta-update volume of the Ozone RocksDB store wrapper. Reported by every service that opens a metadata DB (OM, SCM, DataNode, Recon).
tags:
- rocksdb
- db
- read
- om
- scm
- datanode
x-ozone-group: rdb_metrics
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- rdb_metrics_num_
- rdb_metrics_wal_
x-ozone-aliases:
- RDBStore
- RocksDB gets
- key may exist
- keyMayExist
- getIfExist
- isExist
- DB point reads
- WAL updates
- getUpdatesSince
- WAL delta updates
- DB key gets
x-ozone-metrics: 8
x-ozone-review:
  reviewed: 8
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: num_db_key_may_exist_misses as avoided reads
  why: it counts inconclusive checks followed by a get that found nothing; definite 'no' answers are not counted
  instead: ratio to may_exist_checks as the share of isExist calls that needed a get and found nothing
- term: num_db_key_gets as only plain get calls
  why: it also counts each key of a multiGet and the confirming gets inside isExist and getIfExist
  instead: read it as total point reads
x-ozone-prefer:
- For RocksDB engine internals (compaction, memtable, block cache) use rocksdb.
- For client-visible OM request latency use om_metrics or om_performance.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: RDBMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBMetrics.java
  title: RDBMetrics.java
- id: RDBTable
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBTable.java
  title: RDBTable.java
- id: RDBStore
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBStore.java
  title: RDBStore.java
---

# Overview

RocksDBMetrics is updated by RDBTable and RDBStore in every service that uses Ozone's RocksDB wrapper. The series are per process, not per DB or table. The num_db_key_* counters count point reads, existence checks and their fallback gets. The wal_update_* counters measure the delta updates served through getUpdatesSince, which Recon uses to sync from the OM, so they are non-zero mainly on the OM.

# Use for
* Metadata DB point-read rate per service
* How often getIfExist needs a real read after keyMayExist
* How often isExist needs a confirming get that finds nothing
* Delta update bytes the OM serves to Recon

# Watch out
* Not: num_db_key_may_exist_misses as avoided reads. Why: it counts inconclusive checks followed by a get that found nothing; definite 'no' answers are not counted. Instead: ratio to may_exist_checks as the share of isExist calls that needed a get and found nothing.
* Not: num_db_key_gets as only plain get calls. Why: it also counts each key of a multiGet and the confirming gets inside isExist and getIfExist. Instead: read it as total point reads.
* Prefer: For RocksDB engine internals (compaction, memtable, block cache) use rocksdb.
* Prefer: For client-visible OM request latency use om_metrics or om_performance.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rdb_metrics_num_db_key_get_if_exist_checks` | counter | ops | - | Number of getIfExist calls on RocksDB tables (calls that first check whether the key may exist). | rate() per service. Separate series per process; not per DB. | reviewed | RDBMetrics.java |
| `rdb_metrics_num_db_key_get_if_exist_gets` | counter | ops | - | Number of getIfExist calls that did an actual RocksDB read after the may-exist check passed. Part of `rdb_metrics_num_db_key_get_if_exist_checks`. | rate(); ratio to checks shows how often reads are needed. | reviewed | RDBMetrics.java |
| `rdb_metrics_num_db_key_get_if_exist_misses` | counter | ops | - | Number of getIfExist calls where the read found no key after the check. Part of `rdb_metrics_num_db_key_get_if_exist_gets`. | rate(); compare with gets for false-positive rate. | reviewed | RDBMetrics.java |
| `rdb_metrics_num_db_key_gets` | counter | ops | - | Number of RocksDB point reads by key, including each key of a multiGet and the confirming gets done inside isExist and getIfExist (byte[] paths). | rate() per service. | reviewed | RDBMetrics.java |
| `rdb_metrics_num_db_key_may_exist_checks` | counter | ops | - | Number of RocksDB keyMayExist checks (bloom-filter style pre-checks). | rate() per service. | reviewed | RDBMetrics.java |
| `rdb_metrics_num_db_key_may_exist_misses` | counter | ops | - | Number of isExist calls where keyMayExist was inconclusive and the confirming point-get found no key. Definite no answers from keyMayExist return early and are not counted. Part of `rdb_metrics_num_db_key_may_exist_checks`. | rate(); not a count of avoided reads. Ratio to checks is the share of isExist calls that needed a point-get and found nothing. | reviewed | RDBMetrics.java |
| `rdb_metrics_wal_update_data_size` | counter | bytes | - | Total bytes of RocksDB WAL write batches served to delta-update consumers (Recon) through getUpdatesSince. Counted only when data is returned. | rate() gives bytes/s of delta data served; typically on OM. | reviewed | RDBMetrics.java |
| `rdb_metrics_wal_update_sequence_count` | counter | count | - | Total RocksDB sequence numbers covered by served delta updates (latest returned sequence minus requested sequence). | rate() on the serving OM. | reviewed | RDBMetrics.java |

# Examples

* DB point reads per second per instance (unit `ops`)

```promql
sum by (instance) (rate(rdb_metrics_num_db_key_gets[1m]))
```

* Share of getIfExist needing a RocksDB read (unit `percentunit`)

```promql
sum(rate(rdb_metrics_num_db_key_get_if_exist_gets[5m])) / sum(rate(rdb_metrics_num_db_key_get_if_exist_checks[5m]))
```

* Delta update bytes served per second (unit `Bps`)

```promql
sum by (instance) (rate(rdb_metrics_wal_update_data_size[1m]))
```

# See also
* [RocksDB metadata store](rocksdb/overview.md) - related group
* [Managed RocksDB object leaks](managed_rocks.md) - related group
* [Metadata table cache](table_cache.md) - related group
* [Recon OM sync](recon_sync.md) - related group
* [OM snapshots](../topics/om-snapshots.md) - topic
* [RocksDB health per metadata DB](../topics/rocksdb-health.md) - topic

# Sources

* [RDBMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBMetrics.java)
* [RDBTable.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBTable.java)
* [RDBStore.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/db/RDBStore.java)
