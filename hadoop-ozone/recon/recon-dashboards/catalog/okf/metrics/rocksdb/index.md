# Pages

* [RocksDB metadata store](overview.md) - RocksDB statistics and properties per metadata DB (om_db, scm_db, DataNode container DBs, Recon DBs), reported by OM, SCM, DataNode and Recon: stalls, compaction, caches, reads, writes.
* [Per-column-family properties](cf-properties.md) - Per-table (column family) RocksDB gauges such as estimated keys, live SST size, memtable size, pending compaction and block cache usage. (493 metrics)
* [RocksDB errors and corruption](errors.md) - Background error handler, async read error, corruption, checksum mismatch, file error and merge failure counters, plus two always-0 sentinels (ticker_enum_max, histogram_enum_max). (17 metrics)
* [RocksDB block cache](block-cache.md) - Block cache hits, misses, usage and capacity, split by data, index and filter blocks, plus row and secondary caches. (44 metrics)
* [RocksDB read hits, bloom filters, seek filters](read-hits-and-filters.md) - Where reads are served (memtable, level 0, 1, 2+), bloom filter effectiveness and last-level versus other-level read and seek stats. (27 metrics)
* [RocksDB memtable and flush](memtable-flush.md) - Memtable sizes, immutable memtable count and flush time and bytes for the whole DB. (10 metrics)
* [RocksDB compaction and write stalls](compaction-stalls.md) - Compaction bytes, time, dropped keys, pending compaction bytes, and write stall time. (37 metrics)
* [RocksDB compression and checksums](compression-checksums.md) - Block compression and decompression counts, bytes and time, and block checksum computations. (16 metrics)
* [RocksDB iterators and seeks](iterators.md) - Iterators created and deleted, DB seek time, seek, next and prev counts, bytes read through iterators and reseeks. (12 metrics)
* [RocksDB write path and WAL](write-path-wal.md) - Keys and bytes written, DB write time, WAL bytes and syncs, write batching, transactions and sync time. (25 metrics)
* [RocksDB read path](read-path.md) - Get and MultiGet time, bytes and keys read, file read time, prefetch and readahead, async IO, superversion and table open, file opens. (43 metrics)
* [RocksDB SST files and levels](sst-files-levels.md) - Live SST size, files and bytes per level, estimated keys, table reader memory, tiered (hot, warm, cold) file reads, trash-queue file deletion and backup bytes read and written. (21 metrics)
