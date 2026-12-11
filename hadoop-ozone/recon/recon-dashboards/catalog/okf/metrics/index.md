# DataNode metric groups

* [Container Merkle tree reconciliation](container_merkle.md) - DataNode metrics for container checksum (Merkle tree) file read, write, merge and peer diff, plus the corrupt, missing and diverged blocks and chunks that reconciliation found.
* [DataNode block deletion](block_deleting.md) - DataNode side of block deletion, delete block transactions received from SCM, blocks marked, blocks and bytes actually deleted, pending backlog and failures.
* [DataNode command and report queues](datanode_queue.md) - Backlog gauges on each DataNode for SCM commands waiting or running (per command type) and for container actions, incremental reports and pipeline actions waiting to be sent to SCM and Recon.
* [DataNode container data scanner](container_data.md) - Progress and findings of the background container data scanner (checksum scan of block data) on each DataNode volume, reported by the DataNode.
* [DataNode container metadata scanner](container_metadata.md) - Progress and findings of the background container metadata scanner on each DataNode, reported by the DataNode.
* [DataNode container operations](storage_container.md) - Per-operation counts, latency and bytes of container commands (GetBlock, WriteChunk, PutBlock, ReadBlock) on each DataNode, including short-circuit local reads versus gRPC reads.
* [DataNode container replication tasks](measured_replicator.md) - DataNode counters and cumulative time of push replication tasks (this DataNode sending a container to another), success and failure, bytes transferred and queue wait, reported by each DataNode.
* [DataNode disk balancer](disk_balancer.md) - DataNode disk balancer progress, container moves between volumes of one DataNode (count, bytes, duration, failures) and idle loops, reported by each DataNode.
* [DataNode disk read and write IO](volume_io.md) - Bytes, operation counts and latency of reads and writes on each DataNode HDDS volume (disk throughput, IOPS, latency percentiles), reported by the DataNode.
* [DataNode gRPC server and read executor](xceiver_server.md) - Open client connections and shared read executor threads and queue on each DataNode, to spot read saturation.
* [DataNode Ratis state machine](csm_metrics.md) - Write-path health of each DataNode Ratis container state machine - applyTransaction and startTransaction rate, latency, queueing, failures, data cache and pending transactions. Reported by DataNodes.
* [DataNode replication supervisor](replication_supervisor.md) - DataNode queue and outcome counts of replication and reconstruction tasks (queued, in flight, success, failure, skipped, timeout), reported by each DataNode.
* [DataNode request dispatcher](hdds_dispatcher.md) - Request rate, in-flight requests and mean latency per command type processed by the DataNode HddsDispatcher.
* [DataNode SCM command handlers](command_handler.md) - Per command type counts, queue depth, thread pool use and run time of the handlers that run SCM commands on a DataNode (close container, delete block, replicate and others).
* [DataNode total Ozone storage](datanode_storage.md) - Ozone capacity, used space and used percentage summed over all data volumes of each DataNode, reported by the DataNode.
* [DataNode volume health counts](volume_health.md) - Number of healthy and failed data and metadata volumes on each DataNode, reported by the DataNode volume sets.
* [DataNode volume scanner iterations](background_volume.md) - Counts of background volume scanner iterations and volumes scanned on each DataNode, to check that periodic volume health checks run.
* [DataNode volume space and limits](volume_info.md) - Per-disk capacity, used, available and reserved space, min-free-space limits, rejected writes and scan counts for each DataNode HDDS volume, reported by the DataNode.
* [EC container reconstruction](ec_reconstruction.md) - DataNode counters of erasure-coded container and block group reconstructions that succeeded or failed, reported by the DataNode acting as reconstruction coordinator.
* [On-demand container scanner](on_demand.md) - DataNode on-demand container scanner totals, containers scanned and containers newly marked unhealthy, reported by each DataNode.
* [Ratis client message counters](ratis_client.md) - Per-client counters of Raft gRPC calls started by a Ratis client, for example groupManagement; reported by any service that embeds a Ratis client.

# OM metric groups

* [Bucket quota and usage](bucket_utilization.md) - Per-bucket used bytes, snapshot bytes, namespace counts and quotas as seen by the OM, for capacity and quota dashboards. One series per volume and bucket.
* [OM gRPC server](grpc.md) - Request rate, queue and processing time, bytes and connections of the Ozone Manager gRPC server, used by clients (for example the S3 Gateway) only when the gRPC OM transport is configured; reported by OM only.
* [OM HA leader state](omha_metrics.md) - Shows which Ozone Manager is currently the Ratis leader; one 0/1 value per OM, reported by each OM.
* [OM key and directory deletion](deleting_service.md) - Progress of the OM background services that purge deleted keys and directories and reclaim space (active object store and snapshots). Reported by the OM; only the leader OM does the work.
* [OM key lifecycle expiration](key_lifecycle.md) - Work done by the OM key lifecycle service that expires or moves keys and aborts old multipart uploads under bucket lifecycle rules. Reported by the OM; only the leader does the work.
* [OM request counters](om_metrics.md) - Counts of Ozone Manager requests and failures per operation (key, bucket, volume, multipart upload, snapshot, tenant, trash, ACL) plus bucket, key and volume totals, reported by each OM.
* [OM request latency breakdown](om_performance.md) - Step-by-step latency of OM request handling (lookupKey, getKeyInfo, listKeys, createKey, deleteKey, Ratis submit and apply) plus last-run durations of OM background services, reported by each OM.
* [OM snapshot disk and defrag](om_snapshot.md) - On-disk size and file counts of OM snapshot directories, plus snapshot defragmentation, purge and move-table-keys counters, reported by each OM.
* [OM snapshot SST pruning](sst_file.md) - Progress of the OM background job that strips OMKeyInfo values from the backup SST files kept for snapshot diff (compaction DAG). Reported by the OM.
* [Ozone volume quota and namespace](volume_utilization.md) - Space quota, namespace quota and bucket count per Ozone volume (the namespace entity, not a disk), published by the Ozone Manager.

# SCM metric groups

* [Container balancer progress](container_balancer.md) - Progress of the SCM container balancer: iterations, container moves scheduled, completed, failed or timed out, data moved and datanodes still unbalanced. Reported by the SCM leader.
* [Datanode decommission progress](node_decommission.md) - Progress of datanode decommission and maintenance as seen by the SCM DatanodeAdminMonitor: tracked nodes, pipelines waiting to close and container replication state on those nodes.
* [Replication Manager health](replication_manager.md) - Container health counts, replication work queues, in-flight copies and replication commands of the SCM Replication Manager, for Ratis and EC containers. Reported by SCM, meaningful on the leader.
* [SCM and Recon event queue](event_queue.md) - Backlog, throughput and failures of the internal event queue (datanode reports, node and pipeline state events, safe mode events) per handler, reported by SCM and Recon.
* [SCM block allocation and key delete latency](scm_performance.md) - Latency of allocateBlock and deleteKeyBlocks on SCM, with counts of keys and blocks deleted and failed, plus SCM HA transaction buffer flush time.
* [SCM block deletion and block RPC](scm_block.md) - Block deletion pipeline of SCM (transactions, commands to datanodes, ACKs, pending backlog) and the OM to SCM block location RPC, reported by SCM.
* [SCM container report stats (unused)](scm_metrics.md) - Legacy SCMMetrics container report size, read and write byte and count series on SCM; none of them is updated, so it is only here to explain why they stay 0.
* [SCM container state and reports](scm_container.md) - Container counts by lifecycle state, container report processing, create and delete counts and placement choices, reported by SCM, plus its container location protocol (client and admin calls).
* [SCM datanode protocol RPC](scm_datanode.md) - Rate, mean latency and concurrency of datanode to SCM calls (GetVersion, Register, SendHeartbeat) by message type, reported by SCM.
* [SCM datanode states and capacity](scm_node.md) - Datanode counts by operational state and health, cluster capacity totals and heartbeat or report processing counters, reported by SCM (and Recon) from its node manager.
* [SCM HA leader state](scmha_metrics.md) - Single gauge per SCM saying whether it is the Ratis leader (1) or a follower (0), used to spot SCM failover; reported by every SCM.
* [SCM pipeline lifecycle](scm_pipeline.md) - Pipeline create, destroy and failure counters, creation latency and per-pipeline block allocation counts, reported by SCM.
* [SCM safe mode progress](safe_mode.md) - Whether SCM is in safe mode and how far each exit rule has progressed (datanodes, containers, pipelines), reported by SCM; use it to see why SCM is stuck in safe mode.

# S3 Gateway metric groups

* [S3 Gateway operations](s3_gateway.md) - Per-operation success and failure counts, latencies and byte totals of S3 API requests (PutObject, GetObject, ListBuckets, multipart upload, tagging, ACL), reported by each S3 Gateway.

# Recon metric groups

* [Recon container health task](container_health.md) - Success and failure counts and run duration of Recon's container health task, reported by Recon only.
* [Recon datanode protocol](recon_datanode.md) - Count, duration and in-flight number of datanode protocol messages (register, heartbeat, GetVersion) that DataNodes send to Recon; reported by Recon.
* [Recon namespace summary tree](ns_summary.md) - Invalid-tree detections of the Recon NSSummary namespace tree used for disk usage and file size views. Reported by Recon only.
* [Recon OM sync](recon_sync.md) - How Recon pulls the OM database, by delta updates and by full snapshot download, with counts, latency, bytes and failures; reported by Recon.
* [Recon SCM container sync](recon_scm.md) - Status, duration and container count drift of the sync that copies container state from SCM into Recon, per container state (open, closed, quasi-closed, deleted); reported by Recon.
* [Recon task processing](recon_task.md) - How Recon buffers OM update events and how long each Recon task (container key mapper, file size count, namespace summary, OM table insight) takes to process them; reported by Recon.

# Metric groups shared by every service

* [Component version and finalization](component_version.md) - Software version and apparent (finalized) version of each OM, SCM, DataNode and Recon, used to see rolling upgrade and finalization state.
* [DB checkpoint servlet](db_checkpoint.md) - Checkpoint creation and streaming of the OM and SCM RocksDB checkpoint servlet, used by followers and Recon to bootstrap or sync from the leader. Reported by OM and SCM.
* [Hadoop metrics system health](metrics_system.md) - Snapshot and sink latency, queue size and dropped publishes of the Hadoop metrics system that feeds Prometheus, reported by every Ozone service.
* [Hadoop RPC per method](rpcdetailed.md) - Per-method RPC call counts and processing time on OM, SCM and Recon RPC servers, including leader-redirect exceptions; method names are shared by several protocols.
* [Hadoop RPC server](rpc.md) - Queue, processing time, throughput, connections and auth counters of every Hadoop RPC server port, reported by OM, SCM, DataNode and Recon; chart one service by component label.
* [HTTP server thread pool](http_server2.md) - Jetty thread pool size, idle threads and queued tasks of each service web server (UI, JMX, REST, S3 endpoint), reported by OM, SCM, DataNode, S3 Gateway and Recon.
* [JVM memory, GC, threads, CPU](jvm_metrics.md) - Heap, non-heap, garbage collection, thread-state and CPU load of each Ozone JVM, reported by every service (OM, SCM, DataNode, S3 Gateway, Recon); pick one service with the component label.
* [Kerberos login and group lookup](ugi_metrics.md) - Kerberos login success and failure counts, TGT renewal failures and user group lookup latency in each Ozone JVM, reported by every Ozone service.
* [Managed RocksDB object leaks](managed_rocks.md) - Counters of native RocksDB objects created and objects leaked without close, a native memory leak detector. Reported by every service that uses RocksDB (OM, SCM, DataNode, Recon).
* [Metadata table cache](table_cache.md) - Hit, miss, iteration and size of the in-memory cache Ozone keeps in front of each RocksDB metadata table, reported by the OM and by Recon with one series per table.
* [Netty direct memory](netty_metrics.md) - Used and maximum off-heap (direct) memory of the shaded Netty allocator used by Ratis and gRPC, reported by every service that loads it.
* [OM client protocol and client latency](om_client.md) - OM request counts and durations per request type as seen by the OM server, plus client-side OM RPC latency measured in client processes such as the S3 Gateway.
* [OM double buffer and Recon sync](ozone_manager.md) - OM double buffer flush batching to RocksDB on each OM, and Recon's OM delta and full snapshot sync progress and lag reported by Recon.
* [OM lock wait and hold time](om_lock.md) - How long OM threads wait for and hold the OzoneManagerLock read and write locks, reported by each OM, for finding lock contention behind slow requests.
* [Ozone build info](ozone_build.md) - One info series per service instance with its release version and git revision as labels, reported by every Ozone service; used to show running versions.
* [Ozone client write and hsync](container_client.md) - Write chunk volume and hsync/flush latency measured inside Ozone client processes, reported by the S3 Gateway and by DataNodes (EC reconstruction), not DataNode command latency.
* [Ratis gRPC log appender](ratis_grpc.md) - Leader-to-follower AppendEntries latency, pending requests, replies, retries and snapshot installs for OM, SCM and DataNode Raft groups.
* [Ratis leader election](ratis_leader.md) - Leader election counts, timeouts, election time, leadership transfers and time since the last leader heartbeat, for OM, SCM and DataNode Raft groups.
* [Ratis log write path](ratis_log.md) - Raft log append, flush, sync and cache metrics plus leader-side follower replication progress, reported by OM, SCM and DataNode Ratis groups.
* [Ratis server requests](ratis_server.md) - Raft server view of client requests on OM, SCM and DataNode Ratis groups - request timers, failures, queue and resource limits, retry cache, peer commit index, heartbeat age and gRPC message counts.
* [Ratis state machine apply](ratis_state.md) - Applied and apply-completed Raft log index and takeSnapshot time for the Ratis state machine on OM, SCM and DataNodes.
* [RocksDB access counters](rdb_metrics.md) - Point-read counters and WAL delta-update volume of the Ozone RocksDB store wrapper. Reported by every service that opens a metadata DB (OM, SCM, DataNode, Recon).
* [RocksDB metadata store](rocksdb/index.md) - RocksDB statistics and properties per metadata DB (om_db, scm_db, DataNode container DBs, Recon DBs), reported by OM, SCM, DataNode and Recon: stalls, compaction, caches, reads, writes.
* [XceiverClient connection cache](cache_metrics.md) - Hit, miss, load and size statistics of the XceiverClientManager client connection cache, reported by every process that creates one (OM, DataNode, S3 Gateway).
