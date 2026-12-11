---
type: Ozone Metric Group
title: OM request latency breakdown
description: Step-by-step latency of OM request handling (lookupKey, getKeyInfo, listKeys, createKey, deleteKey, Ratis submit and apply) plus last-run durations of OM background services, reported by each OM.
tags:
- om
- latency
- key
- ratis
- breakdown
x-ozone-group: om_performance
x-ozone-services:
- om
x-ozone-prefixes:
- om_performance_metrics_
x-ozone-aliases:
- lookupKey latency
- getKeyInfo latency
- listKeys latency
- createKey latency
- deleteKey latency
- slow OM
- OM request breakdown
- preExecute
- validateAndUpdateCache
- submit to Ratis
- ACL check time
- key deleting service duration
x-ozone-metrics: 51
x-ozone-review:
  reviewed: 51
  low_confidence: 0
  unresolved: 0
  never_update: 1
x-ozone-not:
- term: sum() of write-path num_ops across the 3 OMs (validate_and_update_cache, create_key_*, delete_key_*)
  why: every OM applies each Ratis log entry, so the sum triples the count
  instead: max across OMs, or one OM
- term: get_object_tagging_acl_check_latency_ns as ACL time
  why: it also receives the total getObjectTagging time
  instead: read it as total latency, not ACL alone
- term: rate() on *_latency_ms gauges or *_avg_time
  why: they are gauges that keep the last run or interval value while idle
  instead: plot as is per OM; for avg_time weight by rate of num_ops to combine
- term: list_keys_ops_per_sec as operations per second
  why: it is keys returned per second by the last listKeys call
  instead: rate(list_keys_latency_ns_num_ops) for call rate
x-ozone-prefer:
- For OM operation counts and failure counters (num_key_creates and similar) use om_metrics; this group is latency only.
- For RPC queue and processing time on the OM use rpc; for lock waiting use om_lock.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OMPerformanceMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMPerformanceMetrics.java
  title: OMPerformanceMetrics.java
- id: KeyManagerImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/KeyManagerImpl.java
  title: KeyManagerImpl.java
- id: OzoneManagerRatisServer
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerRatisServer.java
  title: OzoneManagerRatisServer.java
- id: OmMetadataManagerImpl
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OmMetadataManagerImpl.java
  title: OmMetadataManagerImpl.java
- id: OmMetadataReader
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OmMetadataReader.java
  title: OmMetadataReader.java
- id: OzoneManagerProtocolServerSideTranslatorPB
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/protocolPB/OzoneManagerProtocolServerSideTranslatorPB.java
  title: OzoneManagerProtocolServerSideTranslatorPB.java
- id: SnapshotDefragService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/defrag/SnapshotDefragService.java
  title: SnapshotDefragService.java
- id: DirectoryDeletingService
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/DirectoryDeletingService.java
  title: DirectoryDeletingService.java
---

# Overview

OMPerformanceMetrics holds one rate stat (num_ops, avg_time) per timed step of OM request handling, in nanoseconds, plus a few millisecond gauges that keep the duration of the last run of a background service (KeyDeletingService, DirectoryDeletingService, OpenKeyCleanupService, SnapshotDefragService). Read-path steps are recorded in OmMetadataReader and KeyManagerImpl on the OM that serves the call. Write-path steps are split: preExecute, createKey allocate-block step and submit_to_ratis run only on the OM that received the RPC (the leader), while validate_and_update_cache and the createKey and deleteKey success and failure latencies run in the Ratis apply path on every OM. Sub-steps listed with subset_of are parts of their parent latency; steps without it can run outside the parent timer.

# Use for
* Where time goes inside lookupKey, getKeyInfo or listKeys (ACL, bucket resolve, DB read, block token, datanode sort)
* createKey and deleteKey success versus failure latency
* Cost of the Ratis submit and apply stages of write requests
* Duration of the last key, directory and open-key cleanup and snapshot defrag runs
* listKeys page size and keys per second

# Watch out
* Not: sum() of write-path num_ops across the 3 OMs (validate_and_update_cache, create_key_*, delete_key_*). Why: every OM applies each Ratis log entry, so the sum triples the count. Instead: max across OMs, or one OM.
* Not: get_object_tagging_acl_check_latency_ns as ACL time. Why: it also receives the total getObjectTagging time. Instead: read it as total latency, not ACL alone.
* Not: rate() on *_latency_ms gauges or *_avg_time. Why: they are gauges that keep the last run or interval value while idle. Instead: plot as is per OM; for avg_time weight by rate of num_ops to combine.
* Not: list_keys_ops_per_sec as operations per second. Why: it is keys returned per second by the last listKeys call. Instead: rate(list_keys_latency_ns_num_ops) for call rate.
* Prefer: For OM operation counts and failure counters (num_key_creates and similar) use om_metrics; this group is latency only.
* Prefer: For RPC queue and processing time on the OM use rpc; for lock waiting use om_lock.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `om_performance_metrics_allocate_block_resolve_client_latency_ns` | rate | ns | avg_time, num_ops | Time resolving the client node in OMKeyRequest.allocateBlock (once per request) when OM-side sorting for write is enabled; not limited to streaming write. | Rate stat. Throughput: rate(om_performance_metrics_allocate_block_resolve_client_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | KeyManagerImpl.java:2293 |
| `om_performance_metrics_allocate_block_sort_datanodes_latency_ns` | rate | ns | avg_time, num_ops | Time sorting pipeline datanodes by distance in OMKeyRequest.allocateBlock, once per distinct node set, when OM-side sorting for write is enabled; not limited to streaming write. | Rate stat. Throughput: rate(om_performance_metrics_allocate_block_sort_datanodes_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | KeyManagerImpl.java:2304 |
| `om_performance_metrics_check_access_latency_ns` | rate | ns | avg_time, num_ops | Time of one checkAccess call in the OM metadata reader. | Rate stat. Throughput: rate(om_performance_metrics_check_access_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OmMetadataReader.java:774 |
| `om_performance_metrics_create_key_allocate_block_latency_ns` | rate | ns | avg_time, num_ops | Time spent allocating blocks while handling a createKey request. | Rate stat. Throughput: rate(om_performance_metrics_create_key_allocate_block_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMKeyCreateRequest.java:152 |
| `om_performance_metrics_create_key_failure_latency_ns` | rate | ns | avg_time, num_ops | Latency of createKey requests that failed. | Rate stat. Throughput: rate(om_performance_metrics_create_key_failure_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:203 |
| `om_performance_metrics_create_key_quota_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent checking quota in createKey. | Rate stat. Throughput: rate(om_performance_metrics_create_key_quota_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:199 |
| `om_performance_metrics_create_key_resolve_bucket_and_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink and the ACL check in createKey. | Rate stat. Throughput: rate(om_performance_metrics_create_key_resolve_bucket_and_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:197 |
| `om_performance_metrics_create_key_success_latency_ns` | rate | ns | avg_time, num_ops | Latency of createKey requests that succeeded. | Rate stat. Throughput: rate(om_performance_metrics_create_key_success_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:205 |
| `om_performance_metrics_create_om_response_latency_ns` | rate | ns | avg_time, num_ops | Time converting the Ratis response into an OM response. | Rate stat. Throughput: rate(om_performance_metrics_create_om_response_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerRatisServer.java:261 |
| `om_performance_metrics_create_ratis_request_latency_ns` | rate | ns | avg_time, num_ops | Time converting an OM request into a Ratis request. | Rate stat. Throughput: rate(om_performance_metrics_create_ratis_request_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerRatisServer.java:274 |
| `om_performance_metrics_delete_key_failure_latency_ns` | rate | ns | avg_time, num_ops | Latency of deleteKey and bulk deleteKeys requests that failed with an exception. | Rate stat. Throughput: rate(om_performance_metrics_delete_key_failure_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:401 |
| `om_performance_metrics_delete_key_resolve_bucket_and_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink and the ACL check in deleteKey. | Rate stat. Throughput: rate(om_performance_metrics_delete_key_resolve_bucket_and_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:183 |
| `om_performance_metrics_delete_key_success_latency_ns` | rate | ns | avg_time, num_ops | Latency of deleteKey and bulk deleteKeys requests that succeeded (a deleteKeys call with partial per-key errors still counts here). | Rate stat. Throughput: rate(om_performance_metrics_delete_key_success_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:405 |
| `om_performance_metrics_delete_keys_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time of one per-key ACL check in deleteKeys (bulk delete); num_ops counts keys, not requests. | Rate stat. Throughput: rate(om_performance_metrics_delete_keys_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:413 |
| `om_performance_metrics_delete_keys_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink in deleteKeys (bulk delete). | Rate stat. Throughput: rate(om_performance_metrics_delete_keys_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:409 |
| `om_performance_metrics_directory_deleting_service_latency_ms` | gauge | ms | - | Duration of the last DirectoryDeletingService iteration. | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | DirectoryDeletingService.java:397 |
| `om_performance_metrics_force_container_cache_refresh` | rate | count | avg_time, num_ops | Each sample is 1 if a getKeyInfo (non-head) request forced a container location cache refresh, else 0. The value is a 0/1 flag, not a latency; lookupKey does not record it. | Rate stat. Throughput: rate(om_performance_metrics_force_container_cache_refresh_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. avg_time is the fraction of lookups forcing refresh. | reviewed | KeyManagerImpl.java:2539 |
| `om_performance_metrics_get_bucket_tagging_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on the ACL check in getBucketTagging. | Rate stat. Throughput: rate(om_performance_metrics_get_bucket_tagging_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:461 |
| `om_performance_metrics_get_bucket_tagging_latency_ns` | rate | ns | avg_time, num_ops | End-to-end latency of getBucketTagging. | Rate stat. Throughput: rate(om_performance_metrics_get_bucket_tagging_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:465 |
| `om_performance_metrics_get_bucket_tagging_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink in getBucketTagging. | Rate stat. Throughput: rate(om_performance_metrics_get_bucket_tagging_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:457 |
| `om_performance_metrics_get_key_info_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on the ACL check in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:313 |
| `om_performance_metrics_get_key_info_generate_block_token_latency_ns` | rate | ns | avg_time, num_ops | Time spent generating block tokens in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_generate_block_token_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:317 |
| `om_performance_metrics_get_key_info_latency_ns` | rate | ns | avg_time, num_ops | Overall latency of getKeyInfo. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:309 |
| `om_performance_metrics_get_key_info_read_key_info_latency_ns` | rate | ns | avg_time, num_ops | Time spent reading key info from the DB in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_read_key_info_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:321 |
| `om_performance_metrics_get_key_info_refresh_location_latency_ns` | rate | ns | avg_time, num_ops | Time spent refreshing block locations in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_refresh_location_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:325 |
| `om_performance_metrics_get_key_info_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:329 |
| `om_performance_metrics_get_key_info_sort_datanodes_latency_ns` | rate | ns | avg_time, num_ops | Time spent sorting datanodes in getKeyInfo. Part of `om_performance_metrics_get_key_info_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_get_key_info_sort_datanodes_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:333 |
| `om_performance_metrics_get_object_tagging_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Mixed: records both the getObjectTagging ACL check (OmMetadataReader.java:567) and the total getObjectTagging time (OmMetadataReader.java:587, addGetObjectTaggingLatencyNs writes this metric). Do not read it as ACL latency alone. | Rate stat. Throughput: rate(om_performance_metrics_get_object_tagging_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OmMetadataReader.java:587 |
| `om_performance_metrics_get_object_tagging_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Never updated: getGetObjectTaggingResolveBucketLatencyNs has no caller. getObjectTagging records its resolveBucketLink time in lookup_resolve_bucket_latency_ns instead. | Rate stat. Throughput: rate(om_performance_metrics_get_object_tagging_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:445 |
| `om_performance_metrics_key_deleting_service_latency_ms` | gauge | ms | - | Duration of the last KeyDeletingService iteration (per the field description). | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | OMPerformanceMetrics.java:473 |
| `om_performance_metrics_list_keys_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on the ACL check in listKeys. Part of `om_performance_metrics_list_keys_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_list_keys_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:393 |
| `om_performance_metrics_list_keys_average_pagination` | rate | count | avg_time, num_ops | Number of keys returned per listKeys call (a count, not a time). Despite the name it is a rate stat: avg_time is the mean key count per call. | Rate stat. Throughput: rate(om_performance_metrics_list_keys_average_pagination_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OmMetadataManagerImpl.java:1208 |
| `om_performance_metrics_list_keys_latency_ns` | rate | ns | avg_time, num_ops | Overall latency of listKeys. | Rate stat. Throughput: rate(om_performance_metrics_list_keys_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:353 |
| `om_performance_metrics_list_keys_ops_per_sec` | gauge | other | - | Keys returned per second by the last listKeys call (keyCount / elapsed seconds), not operations per second. | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | OmMetadataManagerImpl.java:1211 |
| `om_performance_metrics_list_keys_read_from_rocks_db_latency_ns` | rate | ns | avg_time, num_ops | Time spent reading from RocksDB in listKeys. | Rate stat. Throughput: rate(om_performance_metrics_list_keys_read_from_rocks_db_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:441 |
| `om_performance_metrics_list_keys_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Time spent on resolveBucketLink in listKeys. Part of `om_performance_metrics_list_keys_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_list_keys_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:397 |
| `om_performance_metrics_lookup_acl_check_latency_ns` | rate | ns | avg_time, num_ops | Time spent on the ACL check in lookupKey. Part of `om_performance_metrics_lookup_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_lookup_acl_check_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:297 |
| `om_performance_metrics_lookup_generate_block_token_latency_ns` | rate | ns | avg_time, num_ops | Time spent generating block tokens in lookupKey. Part of `om_performance_metrics_lookup_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_lookup_generate_block_token_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:289 |
| `om_performance_metrics_lookup_latency_ns` | rate | ns | avg_time, num_ops | Overall latency of lookupKey. | Rate stat. Throughput: rate(om_performance_metrics_lookup_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:281 |
| `om_performance_metrics_lookup_read_key_info_latency_ns` | rate | ns | avg_time, num_ops | Time reading key info from metadata in lookupKey and getObjectTagging. | Rate stat. Throughput: rate(om_performance_metrics_lookup_read_key_info_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:293 |
| `om_performance_metrics_lookup_refresh_location_latency_ns` | rate | ns | avg_time, num_ops | Time spent refreshing block locations in lookupKey. Part of `om_performance_metrics_lookup_latency_ns`. | Rate stat. Throughput: rate(om_performance_metrics_lookup_refresh_location_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:285 |
| `om_performance_metrics_lookup_resolve_bucket_latency_ns` | rate | ns | avg_time, num_ops | Time on resolveBucketLink in lookupKey and getObjectTagging. | Rate stat. Throughput: rate(om_performance_metrics_lookup_resolve_bucket_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:305 |
| `om_performance_metrics_open_key_cleanup_service_latency_ms` | gauge | ms | - | Duration of the last OpenKeyCleanupService iteration (per the field description). | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | OMPerformanceMetrics.java:477 |
| `om_performance_metrics_pre_execute_latency_ns` | rate | ns | avg_time, num_ops | Time of the preExecute step of an OM write request, before it is submitted to Ratis. | Rate stat. Throughput: rate(om_performance_metrics_pre_execute_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMExecutionFlow.java:81 |
| `om_performance_metrics_s3_volume_context_latency_ns` | rate | ns | avg_time, num_ops | Latency of the S3 volume info lookup (s3VolumeInfo). | Rate stat. Throughput: rate(om_performance_metrics_s3_volume_context_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OMPerformanceMetrics.java:301 |
| `om_performance_metrics_snapshot_defrag_service_full_latency_ms` | gauge | ms | - | Duration of the last full snapshot defragmentation. | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | SnapshotDefragService.java:739 |
| `om_performance_metrics_snapshot_defrag_service_inc_latency_ms` | gauge | ms | - | Duration of the last incremental snapshot defragmentation. | Gauge: plot as is per OM, or max across OMs. Value stays until the next run. Do not rate(). | reviewed | SnapshotDefragService.java:750 |
| `om_performance_metrics_submit_to_ratis_latency_ns` | rate | ns | avg_time, num_ops | Time to submit a request to Ratis and get the reply. | Rate stat. Throughput: rate(om_performance_metrics_submit_to_ratis_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerRatisServer.java:268 |
| `om_performance_metrics_validate_and_update_cache_latency_ns` | rate | ns | avg_time, num_ops | Time of validateAndUpdateCache, the local command execution of a request on the Ratis apply path. | Rate stat. Throughput: rate(om_performance_metrics_validate_and_update_cache_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerRequestHandler.java:491 |
| `om_performance_metrics_validate_request_latency_ns` | rate | ns | avg_time, num_ops | Time spent validating an incoming request (request validators) in the RPC translator. | Rate stat. Throughput: rate(om_performance_metrics_validate_request_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerProtocolServerSideTranslatorPB.java:121 |
| `om_performance_metrics_validate_response_latency_ns` | rate | ns | avg_time, num_ops | Time spent validating an outgoing response in the RPC translator. | Rate stat. Throughput: rate(om_performance_metrics_validate_response_latency_ns_num_ops[5m]). Latency: avg_time is a gauge (do not rate it); combine OMs weighted by rate(num_ops). Compare with parent/sibling steps for breakdowns. | reviewed | OzoneManagerProtocolServerSideTranslatorPB.java:135 |

# Never update

These exist in Prometheus but nothing updates them. Do not chart them.

| Metric | Why |
|---|---|
| `om_performance_metrics_get_object_tagging_resolve_bucket_latency_ns` | Never updated: getGetObjectTaggingResolveBucketLatencyNs has no caller. getObjectTagging records its resolveBucketLink time in lookup_resolve_bucket_latency_ns instead. |

# Examples

* lookupKey calls per second per OM (unit `ops`)

```promql
sum by (instance) (rate(om_performance_metrics_lookup_latency_ns_num_ops[1m]))
```

* createKey success latency per OM (unit `ns`)

```promql
max by (instance) (om_performance_metrics_create_key_success_latency_ns_avg_time)
```

* Write requests applied per second (any single OM) (unit `ops`)

```promql
max(rate(om_performance_metrics_validate_and_update_cache_latency_ns_num_ops[1m]))
```

* Ratis submit latency weighted across OMs (unit `ns`)

```promql
sum(rate(om_performance_metrics_submit_to_ratis_latency_ns_num_ops[5m]) * om_performance_metrics_submit_to_ratis_latency_ns_avg_time) / sum(rate(om_performance_metrics_submit_to_ratis_latency_ns_num_ops[5m]))
```

# See also
* [OM request counters](om_metrics.md) - related group
* [OM lock wait and hold time](om_lock.md) - related group
* [OM client protocol and client latency](om_client.md) - related group
* [Hadoop RPC server](rpc.md) - related group
* [OM key and directory deletion](deleting_service.md) - related group
* [OM locks and caches](../topics/om-locks-caches.md) - topic
* [OM request rates and latency](../topics/om-request-rates-latency.md) - topic

# Sources

* [OMPerformanceMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMPerformanceMetrics.java)
* [KeyManagerImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/KeyManagerImpl.java)
* [OzoneManagerRatisServer.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/ratis/OzoneManagerRatisServer.java)
* [OmMetadataManagerImpl.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OmMetadataManagerImpl.java)
* [OmMetadataReader.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OmMetadataReader.java)
* [OzoneManagerProtocolServerSideTranslatorPB.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/protocolPB/OzoneManagerProtocolServerSideTranslatorPB.java)
* [SnapshotDefragService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/snapshot/defrag/SnapshotDefragService.java)
* [DirectoryDeletingService.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/service/DirectoryDeletingService.java)
