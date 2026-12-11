---
type: Ozone Metric Group
title: OM request counters
description: Counts of Ozone Manager requests and failures per operation (key, bucket, volume, multipart upload, snapshot, tenant, trash, ACL) plus bucket, key and volume totals, reported by each OM.
tags:
- om
- requests
- keys
- buckets
- volumes
- multipart
x-ozone-group: om_metrics
x-ozone-services:
- om
x-ozone-prefixes:
- om_metrics_ec_
- om_metrics_finalization_
- om_metrics_num_
x-ozone-aliases:
- OM operations
- key create
- key commit
- key delete
- key lookup
- multipart upload
- MPU
- hsync
- request failures
- number of keys
- number of buckets
- tenant
x-ozone-metrics: 169
x-ozone-review:
  reviewed: 169
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum across OMs of a write counter (num_key_commits, num_key_deletes, num_bucket_creates, num_volume_creates, total_data_committed)
  why: every OM applies each Ratis log entry, so a sum triples the value
  instead: max(...) across OMs, or one OM
- term: sum across OMs of the gauges num_keys, num_buckets, num_volumes, num_dirs, num_files
  why: each OM holds the same metadata, so a sum counts everything once per OM
  instead: max(...) or one OM
- term: num_key_ops (or num_fs_ops) plus the per-operation counters
  why: the total already includes them, and a batch lifecycle or trash delete adds two
  instead: chart the total or the parts, not both added
- term: num_<op> as the success count
  why: it counts requests received, failures included
  instead: num_<op> minus num_<op>_fails, or chart the fails counter next to it
x-ozone-prefer:
- For OM request latency and the stages of key create or commit use om_performance; this group has counts only.
- For snapshot directory size and defrag use om_snapshot; for lifecycle and trash service work use key_lifecycle.
- For S3 Gateway request counts and latency per S3 API use s3_gateway; this group is the OM side.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: OMMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMMetrics.java
  title: OMMetrics.java
- id: OMMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMMetrics.java
  title: OMMetrics.java
- id: TrashOzoneFileSystem
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/TrashOzoneFileSystem.java
  title: TrashOzoneFileSystem.java
- id: OzoneManager
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OzoneManager.java
  title: OzoneManager.java
- id: TrashPolicyOzone
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/TrashPolicyOzone.java
  title: TrashPolicyOzone.java
- id: OMTenantAssignAdminRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantAssignAdminRequest.java
  title: OMTenantAssignAdminRequest.java
- id: OMTenantAssignUserAccessIdRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantAssignUserAccessIdRequest.java
  title: OMTenantAssignUserAccessIdRequest.java
- id: OMTenantCreateRequest
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantCreateRequest.java
  title: OMTenantCreateRequest.java
---

# Overview

OMMetrics holds one counter per OM request type (num_<op>) and, for most of them, a matching num_<op>_fails counter, plus gauges for the number of volumes, buckets, keys, directories, files and snapshots. The counters are updated in the OM request classes (for example OMKeyCommitRequest, OMBucketCreateRequest, OMMultipartUploadCompleteRequest) and in OmMetadataReader for reads. Every OM reports them. num_<op> counts requests received, not successes; the per-operation counters also add one to a total (num_key_ops, num_bucket_ops, num_volume_ops, num_fs_ops, num_tenant_ops), so a total already contains its parts. Write requests are applied on every OM through Ratis and therefore have the same value on all OMs; read requests (lookup, list, info) are counted only on the OM that serves them.

# Use for
* Request rate per operation, for example key commits, deletes or multipart completions per second
* Failure rate of an operation, compared with its request counter
* Committed data throughput (total_data_committed)
* Number of volumes, buckets and keys in the cluster
* Multipart upload, snapshot, tenant and trash operation activity
* Read load per OM (lookup, list, info, linearizable and follower reads)

# Watch out
* Not: sum across OMs of a write counter (num_key_commits, num_key_deletes, num_bucket_creates, num_volume_creates, total_data_committed). Why: every OM applies each Ratis log entry, so a sum triples the value. Instead: max(...) across OMs, or one OM.
* Not: sum across OMs of the gauges num_keys, num_buckets, num_volumes, num_dirs, num_files. Why: each OM holds the same metadata, so a sum counts everything once per OM. Instead: max(...) or one OM.
* Not: num_key_ops (or num_fs_ops) plus the per-operation counters. Why: the total already includes them, and a batch lifecycle or trash delete adds two. Instead: chart the total or the parts, not both added.
* Not: num_<op> as the success count. Why: it counts requests received, failures included. Instead: num_<op> minus num_<op>_fails, or chart the fails counter next to it.
* Prefer: For OM request latency and the stages of key create or commit use om_performance; this group has counts only.
* Prefer: For snapshot directory size and defrag use om_snapshot; for lifecycle and trash service work use key_lifecycle.
* Prefer: For S3 Gateway request counts and latency per S3 API use s3_gateway; this group is the OM side.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `om_metrics_ec_bucket_create_fails_total` | counter | count | - | Failed creates of EC buckets (OMBucketCreateRequest failure path). | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_ec_bucket_create_total` | counter | count | - | Buckets created with EC replication (OMBucketCreateRequest). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_ec_key_create_fails_total` | counter | count | - | Failed EC key creates or commits (incremented in OMKeyCreateRequest and OMKeyCommitRequest failure paths). | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_ec_key_create_total` | counter | count | - | Erasure-coded keys committed (incremented in OMKeyCommitRequest for EC keys). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_finalization_in_progress` | gauge | bool | - | 1 while this OM is monitoring an upgrade finalization, else 0. Read from the meta table at start, set 1 on finalize request, 0 on completion. | Gauge. Plot as is per OM. Do not rate(). Alert if 1 for a long time. | reviewed | OMMetrics.java |
| `om_metrics_get_num_get_key_info_fails` | counter | ops | - | Failed getKeyInfo requests. The name starts with get_num because the Java field is getNumGetKeyInfoFails. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_abort_multipart_upload_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_abort_multipart_uploads` | counter | ops | - | Abort multipart upload requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_add_acl` | counter | ops | - | Add ACL requests received. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_block_allocation_fails` | counter | ops | - | Failures counted in two places: SCM allocateBlock SCMException in OMKeyRequest (preExecute, leader only) and IOException in OMAllocateBlockRequest (every OM). Not a subset of num_block_allocations. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_block_allocations` | counter | ops | - | AllocateBlock requests applied (OMAllocateBlockRequest.validateAndUpdateCache). Not the number of OM-to-SCM calls. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_create_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_creates` | counter | ops | - | Bucket create requests received by this OM. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_delete_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_deletes` | counter | ops | - | Bucket delete requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_info_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_infos` | counter | ops | - | Bucket info requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_list_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_lists` | counter | ops | - | List-buckets requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_ops` | counter | ops | - | Total bucket requests: create, info, update (incl. bucket ACL and owner), delete, list and bucket tagging each add one. Mixes reads (local OM) and writes (every OM). | Counter. Use rate() for the total bucket request rate; sum across OMs. Do not add it to the per-operation counters. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_update_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_bucket_updates` | counter | ops | - | Bucket update requests applied. Covers set property, set owner and bucket add/set/remove ACL requests. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_buckets` | gauge | count | - | Number of buckets. Set from the table row count at start and reload, then +1/-1 on bucket create/delete. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs; never sum. | reviewed | OMMetrics.java |
| `om_metrics_num_cancel_snapshot_diff_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_cancel_snapshot_diffs` | counter | ops | - | Cancel snapshot diff requests. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_commit_multipart_upload_part_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_commit_multipart_upload_parts` | counter | ops | - | Commit multipart upload part requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_complete_multipart_upload_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_complete_multipart_uploads` | counter | ops | - | Complete multipart upload requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_create_directory` | counter | ops | - | createDirectory requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_create_directory_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_create_file` | counter | ops | - | createFile requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_create_file_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_delete_bucket_tagging` | counter | ops | - | Delete bucket tagging requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_delete_bucket_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_delete_object_tagging` | counter | ops | - | Delete object tagging requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_delete_object_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_dirs` | gauge | count | - | Number of directories in the FSO directory table. Set from table counts at OM start and after DB reload or checkpoint install; not updated per request. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs; never sum. | reviewed | OMMetrics.java |
| `om_metrics_num_expired_mpu_abort_request_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_expired_mpu_abort_requests` | counter | ops | - | Expired multipart upload abort requests processed (S3ExpiredMultipartUploadsAbortRequest). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_expired_mpu_aborted` | counter | count | - | Expired multipart uploads actually aborted. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_expired_mpu_parts_aborted` | counter | count | - | Parts removed while aborting expired multipart uploads. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_expired_mpu_submitted_for_abort` | counter | count | - | Expired multipart uploads submitted for abort (adds the batch size). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_files` | gauge | count | - | Number of entries in the FSO file table. Set from table counts at OM start and after DB reload or checkpoint install; not updated per request. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs; never sum. | reviewed | OMMetrics.java |
| `om_metrics_num_follower_read_local_lease_fail_log` | counter | ops | - | Local lease checks refused because the follower applied index lagged the leader commit index by more than the log limit. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_follower_read_local_lease_fail_time` | counter | ops | - | Local lease checks refused because the time since the last leader RPC exceeded the lease time limit. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_follower_read_local_lease_success` | counter | ops | - | Reads served under follower-read local lease. Also incremented on the leader and on the default read path, so it is not follower-only. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_fs_ops` | counter | ops | - | Total filesystem API requests: getFileStatus, createDirectory, createFile, lookupFile, listStatus and recoverLease each add one. Mixes reads (local OM) and writes (every OM). Part of `om_metrics_num_key_ops`. | Counter. Use rate(); sum across OMs. Do not add it to the per-operation counters. | reviewed | OMMetrics.java |
| `om_metrics_num_fso_bucket_creates` | counter | ops | - | Bucket creates for FILE_SYSTEM_OPTIMIZED layout buckets. Part of `om_metrics_num_bucket_creates`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_fso_bucket_deletes` | counter | ops | - | Bucket deletes for FILE_SYSTEM_OPTIMIZED layout buckets. Part of `om_metrics_num_bucket_deletes`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_get_acl` | counter | ops | - | Get ACL requests received. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_get_bucket_tagging` | counter | ops | - | Get bucket tagging requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_get_bucket_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_get_file_status` | counter | ops | - | getFileStatus requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_get_file_status_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_get_key_info` | counter | ops | - | getKeyInfo requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_get_object_tagging` | counter | ops | - | Get object tagging requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_get_object_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_get_service_lists` | counter | ops | - | getServiceList requests received. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_initiate_multipart_upload_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_initiate_multipart_uploads` | counter | ops | - | Initiate multipart upload requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_allocate` | counter | ops | - | Key create/allocate (open key) requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_allocate_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_commit_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_commits` | counter | ops | - | Key commit requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_delete_fails` | counter | count | - | Keys that failed to delete (adds the number of undeleted keys of a batch delete), not requests. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_deletes` | counter | count | - | Keys deleted: 1 per key delete request, the batch size per OMKeysDeleteRequest (success only), plus keys purged by OMDirectoriesPurgeRequestWithFSO. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_h_syncs` | counter | ops | - | Key hsync requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_lifecycle_delete_fails` | counter | count | - | Keys that failed to delete (adds the number of undeleted keys of a batch delete), not requests. Part of `om_metrics_num_key_delete_fails`. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_lifecycle_deletes` | counter | count | - | Keys deleted by lifecycle expiration (adds the batch size, in OMKeysDeleteRequest). Part of `om_metrics_num_key_deletes`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_list_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_lists` | counter | ops | - | List-keys requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_key_lookup` | counter | ops | - | Key lookup requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_key_lookup_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_ops` | counter | ops | - | Total key-level requests: most key, multipart, FS, tagging and getKeyInfo counters each also add one here. A lifecycle or trash batch delete adds two (one in its own incNum call and one in incNumKeyDeletes(count)); directory purge adds none. Mixes reads (local OM) and writes (every OM). | Counter. Use rate() for the total request rate; sum across OMs. Do not add it to the per-operation counters, it already includes them. | reviewed | OMMetrics.java |
| `om_metrics_num_key_rename_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_renames` | counter | ops | - | Key rename requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_key_trash_delete_fails` | counter | count | - | Keys that failed to delete (adds the number of undeleted keys of a batch delete), not requests. Part of `om_metrics_num_key_delete_fails`. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_key_trash_deletes` | counter | count | - | Keys deleted by the trash service (adds the batch size, in OMKeysDeleteRequest). Part of `om_metrics_num_key_deletes`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_keys` | gauge | count | - | Estimated number of keys. Set from table estimates at start and reload, then +1/-1 on key create/delete. May be off after an unclean restart. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs; never sum. | reviewed | OMMetrics.java |
| `om_metrics_num_leader_skip_linearizable_read` | counter | ops | - | Reads the leader served from local state, skipping linearizable read, because config allows it. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_linearizable_read` | counter | ops | - | Reads served through the Ratis linearizable read path (follower, or leader when skip is off). | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_multipart_upload_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_list_multipart_upload_part_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_list_multipart_upload_parts` | counter | ops | - | List multipart upload parts requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_multipart_uploads` | counter | ops | - | List multipart uploads requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_open_files` | counter | ops | - | List open files requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_open_files_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_list_snapshot_diff_job_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_list_snapshot_diff_jobs` | counter | ops | - | List snapshot diff jobs requests. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_status` | counter | ops | - | listStatus requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_list_status_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_lookup_file` | counter | ops | - | lookupFile requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_lookup_file_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_open_key_delete_request_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_open_key_delete_requests` | counter | ops | - | Open key delete requests (OMOpenKeysDeleteRequest) processed. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_open_keys_cleaned` | counter | count | - | Non-hsync open keys deleted by a successful open key cleanup service request (adds the batch size). | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_open_keys_deleted` | counter | count | - | Open keys removed by OMOpenKeysDeleteRequest (one per key). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_open_keys_h_sync_cleaned` | counter | count | - | Expired hsync open keys committed by the open key cleanup service. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_open_keys_submitted_for_deletion` | counter | count | - | Open keys submitted in open key delete requests (adds the batch size, before the keys are checked). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_put_bucket_tagging` | counter | ops | - | Put bucket tagging requests received. Counts requests, not successes. Also adds one to num_bucket_ops. Part of `om_metrics_num_bucket_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_put_bucket_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_put_object_tagging` | counter | ops | - | Put object tagging requests received. Counts requests, not successes. Also adds one to num_key_ops. Part of `om_metrics_num_key_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_put_object_tagging_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_recover_lease` | counter | ops | - | recoverLease requests received (FS API). Counts requests, not successes. Also adds one to num_fs_ops. Part of `om_metrics_num_fs_ops`. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_recover_lease_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_remove_acl` | counter | ops | - | Remove ACL requests received. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_set_acl` | counter | ops | - | Set ACL requests received. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_set_time` | counter | ops | - | Set time requests received (OMKeySetTimesRequest). | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_active` | gauge | count | - | Active snapshots. Recomputed from the snapshot table at start; +1 on snapshot create, -1 on snapshot delete. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_cache_size` | gauge | count | - | Snapshot DB instances open in the OM snapshot cache; incremented when added, decremented when closed (SnapshotCache). | Gauge. Plot as is per OM. Do not rate(). Per OM; not additive across OMs. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_create_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_creates` | counter | ops | - | Snapshot create requests. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_delete_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_deleted` | gauge | count | - | Snapshots marked deleted but not yet purged. Recomputed at start; +1 on snapshot delete, reduced when snapshots are purged. | Gauge. Plot as is per OM. Do not rate(). Use max() across OMs. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_deletes` | counter | ops | - | Snapshot delete requests. | Counter. Use rate() or increase(); applied on every OM through Ratis, so do not sum across OMs; use max() or one OM. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_diff_job_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_diff_jobs` | counter | ops | - | Snapshot diff report generations started (SnapshotDiffManager), not requests received. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_info_fails` | counter | ops | - | Failed requests of the kind counted by the matching success counter, incremented in the request error path. | Counter. Use rate() or increase(); alert on a non-zero rate. Compare with the matching success counter. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_infos` | counter | ops | - | Snapshot info requests. | Counter. Use rate() or increase(); sum across OMs for a cluster total. | reviewed | OMMetrics.java |
| `om_metrics_num_snapshot_list_fails` | counter | count | - | Snapshot list requests on this OM that failed with an exception. Incremented in the catch block of the snapshot list handler. | rate() or increase(); compare with rate of num_snapshot_lists for an error ratio. Sum across OMs. | reviewed | OzoneManager.java:3471 |
| `om_metrics_num_snapshot_lists` | counter | ops | - | Snapshot list requests received by this OM. Incremented at the start of the list call, so failed requests are included. | rate() for request rate; sum across OMs. | reviewed | OzoneManager.java:3450 |
| `om_metrics_num_snapshot_rename_fails` | counter | count | - | Snapshot rename requests that failed in the OM write request handler. | rate() or increase(); ratio against num_snapshot_renames. Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMSnapshotRenameRequest.java:219 |
| `om_metrics_num_snapshot_renames` | counter | ops | - | Snapshot rename requests attempted. Incremented in the request handler before validation, so failures are included. | rate() for request rate. Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMSnapshotRenameRequest.java:127 |
| `om_metrics_num_tenant_assign_admin_fails` | counter | count | - | Multi-tenancy assign-admin requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantAssignAdminRequest.java:245 |
| `om_metrics_num_tenant_assign_admins` | counter | ops | - | Multi-tenancy assign-admin requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantAssignAdminRequest.java:153 |
| `om_metrics_num_tenant_assign_user_fails` | counter | count | - | Multi-tenancy assign-user (access ID) requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantAssignUserAccessIdRequest.java:359 |
| `om_metrics_num_tenant_assign_users` | counter | ops | - | Multi-tenancy assign-user (access ID) requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantAssignUserAccessIdRequest.java:197 |
| `om_metrics_num_tenant_create_fails` | counter | count | - | Tenant create requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantCreateRequest.java:407 |
| `om_metrics_num_tenant_creates` | counter | ops | - | Tenant create requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantCreateRequest.java:241 |
| `om_metrics_num_tenant_delete_fails` | counter | count | - | Tenant delete requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantDeleteRequest.java:265 |
| `om_metrics_num_tenant_deletes` | counter | ops | - | Tenant delete requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantDeleteRequest.java:155 |
| `om_metrics_num_tenant_get_user_infos` | counter | ops | - | Tenant get-user-info requests received by the OM. Also increments num_tenant_ops. Part of `om_metrics_num_tenant_ops`. | rate(); sum across OMs. | reviewed | OzoneManager.java:4330 |
| `om_metrics_num_tenant_lists` | counter | ops | - | Tenant list requests received by the OM. Also increments num_tenant_ops. Part of `om_metrics_num_tenant_ops`. | rate(); sum across OMs. | reviewed | OzoneManager.java:4274 |
| `om_metrics_num_tenant_ops` | counter | ops | - | Total multi-tenancy operations attempted: create, delete, assign/revoke user, assign/revoke admin, list, get user info and list users in tenant. Each of those increments it once. | rate(). Mixes replicated write requests (same on every OM) with reads counted only on the OM that served them, so do not sum across OMs; plot per OM. It already contains the per-operation counters, do not add them. | reviewed | OMMetrics.java:171 |
| `om_metrics_num_tenant_revoke_admin_fails` | counter | count | - | Multi-tenancy revoke-admin requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantRevokeAdminRequest.java:234 |
| `om_metrics_num_tenant_revoke_admins` | counter | ops | - | Multi-tenancy revoke-admin requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantRevokeAdminRequest.java:144 |
| `om_metrics_num_tenant_revoke_user_fails` | counter | count | - | Multi-tenancy revoke-user (access ID) requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantRevokeUserAccessIdRequest.java:265 |
| `om_metrics_num_tenant_revoke_users` | counter | ops | - | Multi-tenancy revoke-user (access ID) requests attempted. Also increments num_tenant_ops. Failures are included. Part of `om_metrics_num_tenant_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMTenantRevokeUserAccessIdRequest.java:164 |
| `om_metrics_num_tenant_tenant_user_lists` | counter | ops | - | Requests to list the users of a tenant. Also increments num_tenant_ops. The doubled 'tenant' comes from the field name numTenantTenantUserLists. Part of `om_metrics_num_tenant_ops`. | rate(); sum across OMs. | reviewed | OzoneManager.java:4394 |
| `om_metrics_num_tenants` | gauge | count | - | Current number of tenants. Set from the tenant cache size, incremented on tenant create and decremented on tenant delete. | Plot as is. Same value on every OM in steady state, so use max or one OM; do not sum across OMs. | reviewed | OMMultiTenantManagerImpl.java:896 |
| `om_metrics_num_trash_active_cycles` | counter | count | - | Trash emptier wakeups on this OM while it is leader and ready. Incremented before the check that the emptier interval has elapsed, so it is not the number of sweeps that listed trash roots. | rate() or increase(). | reviewed | TrashPolicyOzone.java:158 |
| `om_metrics_num_trash_atomic_dir_deletes` | counter | ops | - | Trash directory deletes done as a single atomic operation through the OM trash filesystem. Part of `om_metrics_num_trash_deletes`. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:179 |
| `om_metrics_num_trash_atomic_dir_renames` | counter | ops | - | Trash directory renames done as a single atomic operation through the OM trash filesystem. Part of `om_metrics_num_trash_renames`. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:150 |
| `om_metrics_num_trash_deletes` | counter | ops | - | Delete calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:167 |
| `om_metrics_num_trash_exists` | counter | ops | - | Exists calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:327 |
| `om_metrics_num_trash_fails` | counter | count | - | Failures in the trash emptier (TrashPolicyOzone): errors in the emptier loop, in a root task, or while creating or deleting a checkpoint. One root can add several. | rate() or increase(); alert on any increase. | reviewed | TrashPolicyOzone.java:177 |
| `om_metrics_num_trash_files_deletes` | counter | count | - | Individual files deleted inside the OM trash filesystem during a directory delete (incremented per file in the delete loop). | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:588 |
| `om_metrics_num_trash_files_renames` | counter | count | - | Individual files renamed inside the OM trash filesystem during a directory rename (incremented per file in the rename loop). | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:521 |
| `om_metrics_num_trash_get_file_status` | counter | ops | - | getFileStatus calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:268 |
| `om_metrics_num_trash_get_trash_roots` | counter | ops | - | getTrashRoots calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:292 |
| `om_metrics_num_trash_list_status` | counter | ops | - | listStatus calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:196 |
| `om_metrics_num_trash_renames` | counter | ops | - | Rename calls received by the OM trash filesystem. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:131 |
| `om_metrics_num_trash_roots_enqueued` | counter | count | - | Trash roots (per-user trash directories) queued for emptying by the trash emptier. | rate() or increase(); compare with roots_processed to see backlog. | reviewed | TrashPolicyOzone.java:172 |
| `om_metrics_num_trash_roots_processed` | counter | count | - | Trash roots the trash emptier started processing. Incremented at the start of the task, before the checkpoint delete and create, so it includes roots that then failed. | rate() or increase(). | reviewed | TrashPolicyOzone.java:200 |
| `om_metrics_num_trash_write_requests` | counter | ops | - | Write requests submitted through Ratis by the OM trash filesystem: FSO directory rename and delete, and per-file rename and delete for non-FSO buckets. Incremented in submitRequest before the submit, so failures are included. | rate(); sum across OMs. | reviewed | TrashOzoneFileSystem.java:95 |
| `om_metrics_num_volume_create_fails` | counter | count | - | Volume create requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:129 |
| `om_metrics_num_volume_creates` | counter | ops | - | Volume create requests attempted, including the volume created by a tenant create. Also increments num_volume_ops. Part of `om_metrics_num_volume_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:378 |
| `om_metrics_num_volume_delete_fails` | counter | count | - | Volume delete requests that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:132 |
| `om_metrics_num_volume_deletes` | counter | ops | - | Volume delete requests attempted. Also increments num_volume_ops. Tenant delete removes a volume but does not count here. Part of `om_metrics_num_volume_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:393 |
| `om_metrics_num_volume_info_fails` | counter | count | - | Volume info (get volume) requests that failed. | rate() or increase(); sum across OMs. | reviewed | OMMetrics.java:131 |
| `om_metrics_num_volume_infos` | counter | ops | - | Volume info (get volume) requests that passed the ACL check. Also increments num_volume_ops. Not a superset of info_fails, since ACL denials count only as failures. Part of `om_metrics_num_volume_ops`. | rate(); sum across OMs. | reviewed | OMMetrics.java:388 |
| `om_metrics_num_volume_list_fails` | counter | count | - | List volumes requests (all volumes or by user) that failed. | rate() or increase(); sum across OMs. | reviewed | OzoneManager.java:3142 |
| `om_metrics_num_volume_lists` | counter | ops | - | List volumes requests (all volumes or by user) received by this OM. Also increments num_volume_ops. Part of `om_metrics_num_volume_ops`. | rate(); sum across OMs. | reviewed | OzoneManager.java:3116 |
| `om_metrics_num_volume_ops` | counter | ops | - | Total volume operations attempted: create, update, info, delete and list. Each of those increments it once. | rate(). Mixes replicated write requests (same on every OM) with reads counted only on the OM that served them, so do not sum across OMs; plot per OM. It already contains the per-operation counters, do not add them. | reviewed | OMMetrics.java:49 |
| `om_metrics_num_volume_update_fails` | counter | count | - | Volume update requests (owner, quota) that failed. | rate() or increase(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:130 |
| `om_metrics_num_volume_updates` | counter | ops | - | Volume update requests attempted. Also increments num_volume_ops. Part of `om_metrics_num_volume_ops`. | rate(); Replicated write request: applied on every OM, so values match across OMs; use max or one OM, do not sum. | reviewed | OMMetrics.java:383 |
| `om_metrics_num_volumes` | gauge | count | - | Current number of volumes. Set from the volume table row count at startup and after a snapshot install, incremented on volume create and tenant create, decremented on volume delete. Tenant delete removes the tenant volume but does not decrement it, so it can drift high. | Plot as is. Same on all OMs in steady state; use max or one OM, do not sum. | reviewed | OzoneManager.java:2062 |
| `om_metrics_total_data_committed` | counter | bytes | - | Total bytes of key data committed. Increased by the data size of each key on a successful key commit. | rate() for commit throughput in bytes/s; increase() for volume over a window. Key commits are applied on every OM, so values match across OMs; use max or one OM, do not sum. Resets on restart. | reviewed | OMKeyCommitRequest.java:496 |

# Examples

* Key commits per second (cluster) (unit `ops`)

```promql
max(rate(om_metrics_num_key_commits[1m]))
```

* Committed data throughput (unit `Bps`)

```promql
max(rate(om_metrics_total_data_committed[1m]))
```

* Key lookups per second per OM (unit `ops`)

```promql
sum by (instance) (rate(om_metrics_num_key_lookup[1m]))
```

* Number of buckets (unit `short`)

```promql
max(om_metrics_num_buckets)
```

# See also
* [OM request latency breakdown](om_performance.md) - related group
* [OM client protocol and client latency](om_client.md) - related group
* [OM snapshot disk and defrag](om_snapshot.md) - related group
* [OM key lifecycle expiration](key_lifecycle.md) - related group
* [OM double buffer and Recon sync](ozone_manager.md) - related group
* [S3 Gateway operations](s3_gateway.md) - related group
* [OM key deletion and lifecycle](../topics/om-key-deletion-lifecycle.md) - topic
* [OM request rates and latency](../topics/om-request-rates-latency.md) - topic
* [S3 Gateway request rate, errors and latency](../topics/s3-gateway-requests.md) - topic
* [SCM block allocation and deletion](../topics/scm-block-allocation-deletion.md) - topic

# Sources

* [OMMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMMetrics.java)
* [OMMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OMMetrics.java)
* [TrashOzoneFileSystem.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/TrashOzoneFileSystem.java)
* [OzoneManager.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/OzoneManager.java)
* [TrashPolicyOzone.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/TrashPolicyOzone.java)
* [OMTenantAssignAdminRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantAssignAdminRequest.java)
* [OMTenantAssignUserAccessIdRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantAssignUserAccessIdRequest.java)
* [OMTenantCreateRequest.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-ozone/ozone-manager/src/main/java/org/apache/hadoop/ozone/om/request/s3/tenant/OMTenantCreateRequest.java)
