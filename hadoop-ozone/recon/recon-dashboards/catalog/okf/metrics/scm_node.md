---
type: Ozone Metric Group
title: SCM datanode states and capacity
description: Datanode counts by operational state and health, cluster capacity totals and heartbeat or report processing counters, reported by SCM (and Recon) from its node manager.
tags:
- scm
- datanode
- node
- capacity
- decommission
x-ozone-group: scm_node
x-ozone-services:
- recon
- scm
x-ozone-prefixes:
- scm_node_manager_
x-ozone-aliases:
- healthy nodes
- dead nodes
- stale nodes
- decommissioning nodes
- nodes in maintenance
- in service
- cluster capacity
- heartbeats processed
- node report
- non-writable nodes
- failed volumes
- node manager
x-ozone-metrics: 51
x-ozone-review:
  reviewed: 51
  low_confidence: 0
  unresolved: 0
  never_update: 0
x-ozone-not:
- term: sum the node gauges across scm1, scm2, scm3 or Recon
  why: every SCM and Recon report the same cluster view, so a sum multiplies it
  instead: max, or filter one instance or component="scm"
- term: disk_capacity as the capacity of all nodes
  why: dead in-service nodes are skipped, while decommissioned and maintenance gauges include dead nodes
  instead: total_ozone_capacity (all storage types, dead decommission and maintenance nodes included), or add the DISK gauges of the in-service, decommissioned and maintenance states
- term: total_filesystem_* values of -1 as real values
  why: -1 means filesystem stats are missing from the reports (for example during a rolling upgrade)
  instead: filter them out with > 0
x-ozone-prefer:
- For container counts by state use scm_container; for pipelines use scm_pipeline.
- For capacity of one datanode volume use datanode_storage or volume_info; this group is the cluster total seen by SCM.
status: stable
generated:
  by: claude-code/claude-sonnet-4-6
  at: '2026-12-10T17:43:54Z'
verified:
- by: catalog-review/claude-sonnet-4-6
  at: '2026-12-10T17:45:54Z'
sources:
- id: SCMNodeManager
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeManager.java
  title: SCMNodeManager.java
- id: SCMNodeMetrics
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeMetrics.java
  title: SCMNodeMetrics.java
- id: SCMNodeMetrics-2
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeMetrics.java
  title: SCMNodeMetrics.java
- id: PendingContainerTracker
  resource: https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/PendingContainerTracker.java
  title: PendingContainerTracker.java
---

# Overview

SCMNodeMetrics (registered by SCMNodeManager) publishes one gauge per operational-state x health combination
(for example in_service_healthy_nodes, decommissioning_stale_nodes), recomputed from all known datanodes at each metrics
snapshot. The same class sums storage reports into capacity, used and remaining gauges for DISK and SSD, split into
in-service, decommissioned and maintenance nodes, and reports raw filesystem and total Ozone capacity. Counters count
heartbeats, node reports and command queue reports handled, and the pending container allocation bookkeeping. Every SCM
and Recon report the same node values.

# Use for
* Datanodes by state (healthy, stale, dead) and by operational state (in service, decommissioning, maintenance)
* Cluster capacity, used and remaining space
* Datanodes that cannot take writes, and datanodes with failed volumes
* Heartbeat and report processing rate and failures
* Container allocations pending on datanodes

# Watch out
* Not: sum the node gauges across scm1, scm2, scm3 or Recon. Why: every SCM and Recon report the same cluster view, so a sum multiplies it. Instead: max, or filter one instance or component="scm".
* Not: disk_capacity as the capacity of all nodes. Why: dead in-service nodes are skipped, while decommissioned and maintenance gauges include dead nodes. Instead: total_ozone_capacity (all storage types, dead decommission and maintenance nodes included), or add the DISK gauges of the in-service, decommissioned and maintenance states.
* Not: total_filesystem_* values of -1 as real values. Why: -1 means filesystem stats are missing from the reports (for example during a rolling upgrade). Instead: filter them out with > 0.
* Prefer: For container counts by state use scm_container; for pipelines use scm_pipeline.
* Prefer: For capacity of one datanode volume use datanode_storage or volume_info; this group is the cluster total seen by SCM.

# Metrics

| Metric | Kind | Unit | Series | Meaning | How to chart | Trust | Source |
|---|---|---|---|---|---|---|---|
| `scm_node_manager_all_nodes` | gauge | count | - | Total number of datanodes known to SCM, the sum of all operational-state x health node counts. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeMetrics.java:191 |
| `scm_node_manager_decommissioned_dead_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONED and health is DEAD. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_decommissioned_disk_capacity` | gauge | bytes | - | Sum of capacity over DISK-type storage reports of nodes decommissioning or decommissioned. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_disk_remaining` | gauge | bytes | - | Sum of remaining space over DISK-type storage reports of nodes decommissioning or decommissioned. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_disk_used` | gauge | bytes | - | Sum of SCM-used space (scmUsed, Ozone data) over DISK-type storage reports of nodes decommissioning or decommissioned. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_healthy_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONED and health is HEALTHY. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_decommissioned_ssd_capacity` | gauge | bytes | - | Sum of capacity over SSD-type storage reports of nodes decommissioning or decommissioned. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_ssd_remaining` | gauge | bytes | - | Sum of remaining space over SSD-type storage reports of nodes decommissioning or decommissioned. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_ssd_used` | gauge | bytes | - | Sum of SCM-used space over SSD-type storage reports of nodes decommissioning or decommissioned. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_decommissioned_stale_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONED and health is STALE. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_decommissioning_dead_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONING and health is DEAD. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_decommissioning_healthy_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONING and health is HEALTHY. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_decommissioning_stale_nodes` | gauge | count | - | Number of datanodes whose operational state is DECOMMISSIONING and health is STALE. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_disk_capacity` | gauge | bytes | - | Sum of capacity over DISK-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_disk_remaining` | gauge | bytes | - | Sum of remaining space over DISK-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_disk_used` | gauge | bytes | - | Sum of SCM-used space (scmUsed, Ozone data) over DISK-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_entering_maintenance_dead_nodes` | gauge | count | - | Number of datanodes whose operational state is ENTERING_MAINTENANCE and health is DEAD. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_entering_maintenance_healthy_nodes` | gauge | count | - | Number of datanodes whose operational state is ENTERING_MAINTENANCE and health is HEALTHY. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_entering_maintenance_stale_nodes` | gauge | count | - | Number of datanodes whose operational state is ENTERING_MAINTENANCE and health is STALE. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_maintenance_dead_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_MAINTENANCE and health is DEAD. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_maintenance_healthy_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_MAINTENANCE and health is HEALTHY. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_maintenance_stale_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_MAINTENANCE and health is STALE. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_service_dead_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_SERVICE and health is DEAD. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_service_healthy_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_SERVICE and health is HEALTHY. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_in_service_stale_nodes` | gauge | count | - | Number of datanodes whose operational state is IN_SERVICE and health is STALE. Recomputed from all known nodes at each metrics snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Sum the health/op-state series of one SCM to get totals. | reviewed | SCMNodeManager.java:1185 |
| `scm_node_manager_maintenance_disk_capacity` | gauge | bytes | - | Sum of capacity over DISK-type storage reports of nodes entering or in maintenance. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_maintenance_disk_remaining` | gauge | bytes | - | Sum of remaining space over DISK-type storage reports of nodes entering or in maintenance. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_maintenance_disk_used` | gauge | bytes | - | Sum of SCM-used space (scmUsed, Ozone data) over DISK-type storage reports of nodes entering or in maintenance. Bytes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Compare nodes states by series; never rate(). | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_maintenance_ssd_capacity` | gauge | bytes | - | Sum of capacity over SSD-type storage reports of nodes entering or in maintenance. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_maintenance_ssd_remaining` | gauge | bytes | - | Sum of remaining space over SSD-type storage reports of nodes entering or in maintenance. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_maintenance_ssd_used` | gauge | bytes | - | Sum of SCM-used space over SSD-type storage reports of nodes entering or in maintenance. Bytes. Zero when no SSD volumes. Recomputed at each snapshot. Dead nodes are included (maintenance/decommission is checked before health). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_non_writable_nodes` | gauge | count | - | Number of datanodes that cannot accept new writes: not (IN_SERVICE and HEALTHY), or (no free pending-allocation slot or Ratis metadata space AND no volume with committed >= block size). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeMetrics.java:194 |
| `scm_node_manager_num_hb_processed` | counter | count | - | Heartbeats from registered datanodes processed successfully by SCM. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:608 |
| `scm_node_manager_num_hb_processing_failed` | counter | count | - | Heartbeats ignored because the datanode was not registered with SCM (NodeNotFoundException). | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:611 |
| `scm_node_manager_num_node_command_queue_report_processed` | counter | count | - | Command queue reports from datanodes processed successfully. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:884 |
| `scm_node_manager_num_node_command_queue_report_processing_failed` | counter | count | - | Command queue reports ignored because the datanode was not registered. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:888 |
| `scm_node_manager_num_node_report_processed` | counter | count | - | Node reports (storage reports) from datanodes processed successfully. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:767 |
| `scm_node_manager_num_node_report_processing_failed` | counter | count | - | Node reports ignored because the datanode was not registered. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | SCMNodeManager.java:770 |
| `scm_node_manager_num_pending_containers_added` | counter | count | - | Container allocations recorded as pending on a datanode: successful space check in checkSpaceAndRecordAllocation plus recordAllocation calls without a space check. | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | PendingContainerTracker.java:219 |
| `scm_node_manager_num_pending_containers_removed` | counter | count | - | Pending container allocations removed from a datanode's pending bucket (only when the container was actually present). | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | PendingContainerTracker.java:292 |
| `scm_node_manager_num_skipped_full_node_container_allocation` | counter | count | - | Times a datanode was skipped for a new container because its pending allocations left too little space (checkSpaceAndAdd returned false). | Counter. Use rate() or increase(); sum across SCMs if needed. It resets on SCM restart. | reviewed | PendingContainerTracker.java:221 |
| `scm_node_manager_ssd_capacity` | gauge | bytes | - | Sum of capacity over SSD-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Zero when no SSD volumes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_ssd_remaining` | gauge | bytes | - | Sum of remaining space over SSD-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Zero when no SSD volumes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_ssd_used` | gauge | bytes | - | Sum of SCM-used space over SSD-type storage reports of in-service nodes that are healthy or stale (dead in-service nodes are skipped). Bytes. Zero when no SSD volumes. Recomputed at each snapshot. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1210 |
| `scm_node_manager_total_filesystem_available` | gauge | bytes | - | Raw filesystem available space summed over non-failed storage reports of in-service healthy or stale nodes plus all maintenance and decommission nodes, dead ones included. Bytes. -1 when no report has filesystem stats or any non-failed report lacks them (e.g. mid rolling upgrade). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Filter out -1. | reviewed | SCMNodeManager.java:1223 |
| `scm_node_manager_total_filesystem_capacity` | gauge | bytes | - | Raw filesystem capacity summed over non-failed storage reports of in-service healthy or stale nodes plus all maintenance and decommission nodes, dead ones included. Bytes. -1 when no report has filesystem stats or any non-failed report lacks them (e.g. mid rolling upgrade). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Filter out -1 before charting. | reviewed | SCMNodeManager.java:1221 |
| `scm_node_manager_total_filesystem_used` | gauge | bytes | - | Raw filesystem used space (capacity minus available) summed over non-failed storage reports of in-service healthy or stale nodes plus all maintenance and decommission nodes, dead ones included. Bytes. -1 when no report has filesystem stats or any non-failed report lacks them (e.g. mid rolling upgrade). | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. Filter out -1. | reviewed | SCMNodeManager.java:1222 |
| `scm_node_manager_total_ozone_capacity` | gauge | bytes | - | Sum of capacity over all storage reports of any type (not only DISK and SSD, failed volumes included) of in-service healthy or stale nodes plus all maintenance and decommission nodes, dead ones included. Bytes. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1218 |
| `scm_node_manager_total_ozone_used` | gauge | bytes | - | Sum of SCM-used bytes (Ozone data) over all storage reports (failed volumes included) of in-service healthy or stale nodes plus all maintenance and decommission nodes, dead ones included. Bytes. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1219 |
| `scm_node_manager_total_pending_container_slots` | gauge | count | - | Total number of container allocations SCM has recorded as pending (not yet visible in datanode reports), summed over all datanodes. Recomputed at every metrics snapshot (getNodeStatistics); not updated while SCM knows no datanodes. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeManager.java:1529 |
| `scm_node_manager_volume_failures` | gauge | count | - | Number of datanodes (not volumes) with at least one failed volume, counted from the failed volume count in each datanode's last report. | Gauge from SCM. Plot as is. All SCMs and Recon report the same value (checked on a 3-SCM cluster), so use max or one instance and never sum across SCMs. do not sum across SCMs. | reviewed | SCMNodeMetrics.java:203 |

# Examples

* Datanodes in service by health (unit `short`)

```promql
max by (__name__) ({__name__=~"scm_node_manager_in_service_(healthy|stale|dead)_nodes", component="scm"})
```

* Cluster Ozone used fraction of capacity (unit `percentunit`)

```promql
max(scm_node_manager_total_ozone_used) / max(scm_node_manager_total_ozone_capacity)
```

* Heartbeats processed per second (unit `ops`)

```promql
sum(rate(scm_node_manager_num_hb_processed{component="scm"}[1m]))
```

* Non-writable datanodes (unit `short`)

```promql
max(scm_node_manager_non_writable_nodes)
```

# See also
* [SCM container state and reports](scm_container.md) - related group
* [SCM pipeline lifecycle](scm_pipeline.md) - related group
* [SCM datanode protocol RPC](scm_datanode.md) - related group
* [SCM safe mode progress](safe_mode.md) - related group
* [Datanode decommission progress](node_decommission.md) - related group
* [SCM and Recon event queue backlog](../topics/event-queues.md) - topic
* [SCM container balancer](../topics/scm-container-balancer.md) - topic
* [SCM datanode health and decommission](../topics/scm-node-health-decommission.md) - topic
* [SCM pipelines](../topics/scm-pipelines.md) - topic
* [SCM safe mode](../topics/scm-safe-mode.md) - topic

# Sources

* [SCMNodeManager.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeManager.java)
* [SCMNodeMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeMetrics.java)
* [SCMNodeMetrics.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/SCMNodeMetrics.java)
* [PendingContainerTracker.java](https://github.com/apache/ozone/blob/a36867e6b1f1c2b68a2ea83ba3a30f967769b074/hadoop-hdds/server-scm/src/main/java/org/apache/hadoop/hdds/scm/node/PendingContainerTracker.java)
