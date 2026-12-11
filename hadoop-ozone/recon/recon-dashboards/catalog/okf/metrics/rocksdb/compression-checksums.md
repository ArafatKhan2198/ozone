---
type: Ozone Metric Group
title: RocksDB compression and checksums
description: Block compression and decompression counts, bytes and time, and block checksum computations.
tags:
- rocksdb
- om
- scm
- compaction
- cache
- latency
x-ozone-group: rocksdb
x-ozone-services:
- datanode
- om
- recon
- scm
x-ozone-prefixes:
- rocksdb_<db>_bytes_
- rocksdb_<db>_file_
- rocksdb_<db>_number_
x-ozone-aliases:
- write stall
- block cache hit ratio
- pending compaction
- compaction backlog
- memtable
- SST files
- WAL sync
- bloom filter
- om.db
- metadata db slow
- RocksDB statistics
- LSM tree
x-ozone-metrics: 16
x-ozone-review:
  reviewed: 0
  low_confidence: 0
  unresolved: 0
  never_update: 0
status: draft
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: RocksDBStoreMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java
  title: RocksDBStoreMetrics.java
- id: RocksDBStoreMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java
  title: RocksDBStoreMetrics.java
---

# Overview

Block compression and decompression counts, bytes and time, and block checksum computations.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `rocksdb_<db>_block_checksum_compute_count` | counter | count | - | RocksDB ticker BLOCK_CHECKSUM_COMPUTE_COUNT: Block checksums computed when reading blocks. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_compressed_from` | counter | bytes | - | RocksDB ticker BYTES_COMPRESSED_FROM: Uncompressed input bytes passed to block compression. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_compressed_to` | counter | bytes | - | RocksDB ticker BYTES_COMPRESSED_TO: Compressed output bytes produced by block compression. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_compression_bypassed` | counter | bytes | - | RocksDB ticker BYTES_COMPRESSION_BYPASSED: Bytes of blocks where compression was skipped. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_compression_rejected` | counter | bytes | - | RocksDB ticker BYTES_COMPRESSION_REJECTED: Bytes of blocks whose compressed form was rejected because the gain was too small. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_decompressed_from` | counter | bytes | - | RocksDB ticker BYTES_DECOMPRESSED_FROM: Compressed input bytes passed to block decompression. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_bytes_decompressed_to` | counter | bytes | - | RocksDB ticker BYTES_DECOMPRESSED_TO: Uncompressed output bytes produced by block decompression. Cumulative since the DB statistics started. <db> is the Ozone RocksDB instance (for example om, scm, container store). | Use rate() or increase() per db and node; sum by db across nodes if needed. Do not plot the raw total as a rate. | unreviewed (medium) | RocksDBStoreMetrics.java:187 |
| `rocksdb_<db>_compression_times_nanos` | gauge | ns | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB COMPRESSION_TIMES_NANOS from the DB Statistics object: Time to compress one block. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_decompression_times_nanos` | gauge | ns | average, max, median, percentile95, percentile99, standarddeviation | Histogram stat of RocksDB DECOMPRESSION_TIMES_NANOS from the DB Statistics object: Time to decompress one block. The stat is average, median, p95, p99, standard deviation or max, as the series suffix says. <db> is the Ozone RocksDB instance (for example om, scm, container store). Values come from RocksDB's histogram since statistics start, not a recent window. | Plot as is, per node and per db. Never rate() it. Never average percentiles across nodes; use max across nodes for the worst case. Suffix average/median/percentile95/percentile99/max/standarddeviation each is a separate gauge. | unreviewed (medium) | RocksDBStoreMetrics.java:157 |
| `rocksdb_<db>_file_read_verify_db_checksum_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file read latency for VerifyChecksum reads. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_file_read_verify_file_checksums_micros` | gauge | us | average, max, median, percentile95, percentile99, standarddeviation | Distribution of file read latency for VerifyFileChecksums reads. Exported as six gauges (average, median, percentile95, percentile99, standarddeviation, max) read from the RocksDB Statistics histogram at each snapshot. <db> is the RocksDB instance name. | Plot each gauge as is, per node and per <db>. Never rate() it and never average percentiles across nodes. The histogram covers all samples since the DB opened (or since statistics were reset), so it reacts slowly to recent changes. | unreviewed (medium) | RocksDBStoreMetrics.java:157-181 |
| `rocksdb_<db>_number_block_compressed` | counter | count | - | Number of data blocks compressed when writing SST files (RocksDB ticker NUMBER_BLOCK_COMPRESSED). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_block_compression_bypassed` | counter | count | - | Number of blocks written without compression because compression was bypassed for them (RocksDB ticker NUMBER_BLOCK_COMPRESSION_BYPASSED). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_block_compression_rejected` | counter | count | - | Number of blocks that were compressed but stored uncompressed because the saving was too small (RocksDB ticker NUMBER_BLOCK_COMPRESSION_REJECTED). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_number_block_decompressed` | counter | count | - | Number of data blocks decompressed on reads (RocksDB ticker NUMBER_BLOCK_DECOMPRESSED). Cumulative since the RocksDB Statistics object was created; <db> is the RocksDB instance (for example the OM or SCM DB). | rate() or increase() per node; sum across nodes if needed. Do not plot the raw cumulative value. | unreviewed (medium) | RocksDBStoreMetrics.java:195 |
| `rocksdb_<db>_verify_checksum_read_bytes` | counter | bytes | - | RocksDB ticker VERIFY_CHECKSUM_READ_BYTES: bytes read to verify checksums. Cumulative since the DB was opened. | Counter: use rate() or increase(), per DB instance; sum across nodes is fine. | unreviewed (medium) | RocksDBStoreMetrics.java:191 |

# See also
* [RocksDB metadata store overview](overview.md) - group overview

# Sources

* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
* [RocksDBStoreMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/framework/src/main/java/org/apache/hadoop/hdds/utils/RocksDBStoreMetrics.java)
