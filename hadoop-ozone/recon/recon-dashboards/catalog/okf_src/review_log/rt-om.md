# rt-om review log
- topics/om-ha-ratis.md: x-ozone-aliases: "leader election", "failover", "follower lag", "HA", "Ratis latency" -> "OM leader election", "OM failover", "OM follower lag", "OM HA", "OM Ratis latency" (collided with ratis-consensus aliases)
- topics/om-ha-ratis.md: Key metrics heartbeat row: "(`om2`, `om3` likewise)" -> "(one series per follower)" (live: only om1, om2 series, on leader om3)
- topics/om-ha-ratis.md: Panels: shortened last bullet to stay under 5,000 characters
- topics/om-snapshots.md: x-ozone-aliases: "backlog" -> "prune queue" (collided with om-key-deletion-lifecycle; the snapshot backlog is the SST prune queue)
- topics/om-snapshots.md: checkpoint example and row: added {component="om"} (db_checkpoint_metrics_* also exported by SCM, live count by component: scm 18, om 18; example returned 6 series, now 3)
- topics/om-snapshots.md: rdb_metrics row: added {component="om"} (rdb_metrics_* also exported by datanode, scm, recon)
- topics/om-key-deletion-lifecycle.md: x-ozone-aliases: "space reclaim", "backlog" -> "OM space reclaim", "OM deletion backlog"; removed "trash", "snapshot deletion" (collide with block-deletion, scm and om-snapshots topics; no trash or snapshot-deletion row in this page)
- topics/om-locks-caches.md: x-ozone-aliases: removed "slow OM" (belongs to om-request-rates-latency); "block cache" -> "OM block cache" (collided with rocksdb-health)
- topics/om-locks-caches.md: cache_metrics row: added {component="om"} note (also exported by datanode, s3g)
- topics/om-request-rates-latency.md: no change (all metrics, kinds, HA max/sum advice, examples verified against group pages and live Prometheus)
Checked, no change: all 31 examples return series; links resolve; x-ozone-groups all used; no Never-update metric recommended (om_performance get_object_tagging_resolve_bucket_latency_ns and db_checkpoint num_incremental/sst_excluded only named as never updating).
Unresolved: none.
Note: db_checkpoint_metrics_last_checkpoint_creation_time_taken is not updated by the OM inode-based servlet per the group page; left as is (not verified which servlet serves traffic).
