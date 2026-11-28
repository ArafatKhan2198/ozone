// Shape of `data` returned by recon.call(tool, args) for each Code Mode tool.
// Field names are exactly what Recon returns. Fields that are null or zero may be absent.
// Sizes are bytes. Times are epoch milliseconds. Ids are numbers unless noted.

type Status = "OK" | "PATH_NOT_FOUND" | "TYPE_NOT_APPLICABLE" | "INITIALIZING" | string;
type Replicas = ContainerReplica[];
interface ContainerReplica { datanodeUuid: string; datanodeHost: string; state: string; firstSeenTime: number; lastSeenTime: number; }
// A pipeline as stored by SCM. Use it for counting and ids only.
type ScmPipeline = { [field: string]: unknown };

interface StorageReport {
  capacity: number; used: number; remaining: number; committed: number;
  minimumFreeSpace: number; reserved: number;
  filesystemCapacity: number; filesystemUsed: number; filesystemAvailable: number;
}

interface Datanode {
  uuid: string; hostname: string;
  state: "HEALTHY" | "STALE" | "DEAD" | string;
  operationalState: "IN_SERVICE" | "DECOMMISSIONING" | "DECOMMISSIONED" | "ENTERING_MAINTENANCE" | "IN_MAINTENANCE" | string;
  lastHeartbeat: number;
  datanodeStorageReport: StorageReport;   // not "storageReport"
  pipelines: { pipelineID: string; replicationType: string; replicationFactor: string; leaderNode: string }[];
  containers: number; openContainers: number; leaderCount: number;
  version: string; networkLocation: string;
}

interface Pipeline {
  pipelineId: string; status: "OPEN" | "CLOSED" | "ALLOCATED" | "DORMANT" | string;
  leaderNode: string; replicationType: string; replicationFactor: string; containers: number;
  duration: number; leaderElections: number; lastLeaderElection: number;
  datanodes: { uuidString: string; hostName: string; ipAddress: string; persistedOpState: string }[];
}

interface UnhealthyContainer {
  containerID: number;
  containerState: "MISSING" | "UNDER_REPLICATED" | "OVER_REPLICATED" | "MIS_REPLICATED" | "REPLICA_MISMATCH" | string;
  unhealthySince: number; expectedReplicaCount: number; actualReplicaCount: number; replicaDeltaCount: number;
  reason?: string; keys: number; pipelineID: string; replicas: Replicas;
}
// Counts are global (all pages). `containers` is one page. Next page: the tool follows `lastKey`.
interface UnhealthyContainers {
  missingCount: number; underReplicatedCount: number; overReplicatedCount: number;
  misReplicatedCount: number; replicaMismatchCount: number;
  firstKey: number; lastKey: number; containers: UnhealthyContainer[];
}

interface Mismatches {
  containerDiscrepancyInfo: { containerId: number; numberOfKeys: number; pipelines: ScmPipeline[]; existsAt?: "OM" | "SCM" }[];
  lastKey?: number;
}

// A key listed by open keys or delete-pending dirs.
interface KeyEntry {
  key: string; path: string; size: number; replicatedSize: number;
  creationTime: number; modificationTime: number; isKey: boolean; inStateSince?: number;
  replicationInfo?: unknown;
}
// A key listed by listKeys. Use volumeName, bucketName and keyName. `key` is an internal id path.
interface ListedKey {
  volumeName: string; bucketName: string; keyName: string; dataSize: number;
  size: number; replicatedSize: number; creationTime: number; modificationTime: number;
  isKey: boolean; path: string;
  replicationInfo: { replicationType: "RATIS" | "EC" | string; replicationFactor?: string; requiredNodes: number };
}
// A key listed by containers_keys. Times are ISO-8601 strings. blockIds maps key version to its blocks in this container.
interface ContainerKey {
  volume: string; bucket: string; key: string; completePath: string; dataSize: number;
  creationTime: string; modificationTime: string; versions: number[];
  blockIds: { [version: string]: { containerID: number; localID: number }[] };
}
// keys_open and keys_deletePending: when nothing matches, data is a string like '{"message": "No keys matched..."}'.
interface KeyInsights {
  lastKey: string; replicatedDataSize: number; unreplicatedDataSize: number; status: Status;
  fso?: KeyEntry[]; nonFSO?: KeyEntry[];                                   // keys_open
  deletedKeyInfo?: { omKeyInfoList: { volumeName: string; bucketName: string; keyName: string; dataSize: number }[] }[]; // keys_deletePending
  deletedDirInfo?: KeyEntry[];                                             // keys_deletePending_dirs
}

interface Volume {
  name: string; owner: string; admin: string;
  quotaInBytes: number;        // -1 means no quota
  quotaInNamespace: number;    // -1 means no quota
  usedNamespace: number; creationTime: number; modificationTime: number;
}
interface Bucket {
  volumeName: string; name: string; owner: string;
  bucketLayout: "FILE_SYSTEM_OPTIMIZED" | "OBJECT_STORE" | "LEGACY";   // FSO, OBS, LEGACY
  storageType: string; versioning: boolean;
  usedBytes: number;           // replicated bytes used, per OM. Not namespace_usage size
  snapshotUsedBytes: number;
  quotaInBytes: number;        // -1 means no quota
  quotaInNamespace: number;    // -1 means no quota
  usedNamespace: number;       // files and directories, not a file count
  creationTime: number; modificationTime: number;
}

interface ReconToolData {
  api_v1_clusterState: {
    storageReport: StorageReport; totalDatanodes: number; healthyDatanodes: number; pipelines: number;
    containers: number; openContainers: number; missingContainers: number; deletedContainers: number;
    volumes: number; buckets: number; keys: number; keysPendingDeletion: number; deletedDirs: number;
  };
  api_v1_datanodes: { totalCount: number; datanodes: Datanode[] };
  api_v1_pipelines: { totalCount: number; pipelines: Pipeline[] };
  // Note the extra data level: result.data.data.containers. Page cursor is data.data.prevKey.
  api_v1_containers: { data: { totalCount: number; prevKey: number; containers: { containerID: number; numberOfKeys: number; pipelines?: ScmPipeline[] }[] } };
  api_v1_containers_missing: {
    totalCount: number;
    containers: { containerID: number; missingSince: number; keys: number; pipelineID: string; replicas: Replicas }[];
  };
  api_v1_containers_unhealthy: UnhealthyContainers;
  api_v1_containers_unhealthy_state: UnhealthyContainers;
  // A bare array, not an object.
  api_v1_containers_deleted: { containerId: number; numberOfKeys: number; containerState: string; stateEnterTime: number; lastUsed: number; usedBytes: number; replicationFactor: string }[];
  api_v1_containers_mismatch: Mismatches;
  api_v1_containers_mismatch_deleted: Mismatches;
  api_v1_containers_quasiClosed: {
    quasiClosedCount: number; firstKey: number; lastKey: number;
    containers: { containerID: number; pipelineID: string; keys: number; stateEnterTime: number; expectedReplicaCount: number; actualReplicaCount: number; replicas: Replicas }[];
  };
  // Keys with blocks in container containerId. totalCount is the container's key count (all pages).
  // A page can hold fewer keys than limit (deleted keys are skipped); next page: the tool follows lastKey.
  api_v1_containers_keys: { totalCount: number; lastKey: string; keys: ContainerKey[] };
  api_v1_keys_open: KeyInsights | string;
  api_v1_keys_open_summary: { totalOpenKeys: number; totalReplicatedDataSize: number; totalUnreplicatedDataSize: number };
  api_v1_keys_open_mpu_summary: { totalOpenMPUKeys: number; totalReplicatedDataSize: number; totalDataSize: number };
  api_v1_keys_deletePending: KeyInsights | string;
  api_v1_keys_deletePending_summary: { totalDeletedKeys: number; totalReplicatedDataSize: number; totalUnreplicatedDataSize: number };
  api_v1_keys_deletePending_dirs: KeyInsights;
  api_v1_keys_deletePending_dirs_summary: { totalDeletedDirectories: number };   // has no byte field
  api_v1_keys_listKeys: {
    status: Status; path: string; replicatedDataSize: number; unReplicatedDataSize: number;
    lastKey?: string; keys: ListedKey[];
  };
  // totalCount here is the number of items in THIS page, not the total. Totals: api_v1_clusterState, or page to the end.
  api_v1_volumes: { totalCount: number; volumes: Volume[] };
  api_v1_buckets: { totalCount: number; buckets: Bucket[] };
  // lastTaskRunStatus: 0 means the last run succeeded, -1 means it failed. isCurrentTaskRunning: 1 means running.
  api_v1_task_status: { taskName: string; lastUpdatedTimestamp: number; lastUpdatedSeqNumber: number; lastTaskRunStatus: number; isCurrentTaskRunning: number }[];
  // One row per volume, bucket and size bin. fileSize is the bin's upper bound in bytes.
  api_v1_utilization_fileCount: { volume?: string; bucket?: string; fileSize: number; count: number }[];
  api_v1_utilization_containerCount: { containerSize: number; count: number }[];
  api_v1_namespace_summary: {
    status: Status; path: string; type: "ROOT" | "VOLUME" | "BUCKET" | "DIRECTORY" | "KEY" | "UNKNOWN";
    countStats: { numVolume: number; numBucket: number; numDir: number; numKey: number };   // numKey is the file count
    objectInfo: { quotaInBytes: number; quotaInNamespace: number; usedNamespace: number; creationTime: number; modificationTime: number };
  };
  api_v1_namespace_usage: {
    status: Status; path: string;
    size: number;                // logical bytes
    sizeWithReplica: number;     // replicated bytes. -1 when replica was not requested
    sizeDirectKey: number; subPathCount: number;
    subPaths: { path: string; size: number; sizeWithReplica: number; isKey: boolean }[];
  };
  api_v1_namespace_quota: { status: Status; allowed: number; used: number };   // allowed <= 0 means no quota
  // dist[i] is the file count in bin i: bin 0 is up to 1 KiB, and each bin doubles (bin 1 is up to 2 KiB).
  api_v1_namespace_dist: { status: Status; dist: number[] };
}
