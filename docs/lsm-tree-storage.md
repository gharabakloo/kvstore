# LSM-Tree Storage Engine

This document describes the Log-Structured Merge-Tree (LSM-tree) storage engine implementation used in the kvstore project.

## Overview

An LSM-tree is a data structure designed for write-intensive workloads. It provides high write throughput by converting random writes into sequential writes, at the cost of slightly higher read latency.

**Key Properties:**
- **Write-optimized**: All writes go to memory first, then batched to disk
- **Immutable on-disk files**: SSTables are never modified after creation
- **Background maintenance**: Compaction runs asynchronously to merge files

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Write Path                               │
│  Client Request → WAL → Memtable → (async) SSTable              │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        Read Path                                │
│  Client Request → Memtable → Immutable Memtables → SSTables     │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                     Storage Hierarchy                           │
│                                                                 │
│  ┌──────────────┐                                               │
│  │   Memtable   │  ← Active writes (in-memory)                  │
│  │  (Skip List) │                                               │
│  └──────────────┘                                               │
│         │                                                       │
│         ▼                                                       │
│  ┌──────────────┐                                               │
│  │  Immutable   │  ← Frozen memtables awaiting flush            │
│  │  Memtables   │                                               │
│  └──────────────┘                                               │
│         │                                                       │
│         ▼                                                       │
│  ┌──────────────┐                                               │
│  │   Level 0    │  ← Recently flushed (may overlap)             │
│  │   SSTables   │                                               │
│  └──────────────┘                                               │
│         │                                                       │
│         ▼                                                       │
│  ┌──────────────┐                                               │
│  │  Level 1-N   │  ← Compacted (non-overlapping per level)      │
│  │   SSTables   │                                               │
│  └──────────────┘                                               │
└─────────────────────────────────────────────────────────────────┘
```

## Components

### 1. Memtable

The memtable is an in-memory buffer that receives all writes. It uses a **skip list** data structure for O(log n) operations.

**Location:** `pkg/storage/memtable.go`

```go
type Memtable struct {
    id        uint64
    skipList  *SkipList    // Concurrent skip list
    maxSize   int64        // Flush threshold (default 64MB)
    frozen    atomic.Bool  // Prevents writes when frozen
    bloom     *BloomFilter // For faster negative lookups
}
```

**Key Operations:**
- `Put(key, value, timestamp)` - Insert or update entry
- `Get(key)` - Retrieve value (excludes tombstones/expired)
- `Delete(key, timestamp)` - Insert tombstone marker
- `ShouldFlush()` - Check if size exceeds threshold

**Configuration:**
```go
// Default: 64MB memtable
const DefaultMemtableSize = 64 * 1024 * 1024
```

### 2. Write-Ahead Log (WAL)

The WAL ensures durability by persisting writes before acknowledging them. If the system crashes, the WAL is replayed to recover the memtable state.

**Location:** `pkg/storage/wal.go`

**Sync Modes:**

| Mode | Value | Description | Trade-off |
|------|-------|-------------|-----------|
| `WALSyncNone` | 0 | No sync | Fastest, risk of data loss |
| `WALSyncPeriodic` | 1 | Periodic sync | Balanced (default) |
| `WALSyncAlways` | 2 | Sync every write | Slowest, most durable |

**Record Fragmentation:**

Large records are split across 32KB blocks:

```
┌─────────────────────────────────────────┐
│              32KB Block                 │
├─────────┬────────┬──────┬───────────────┤
│ CRC (4) │ Len(2) │ Type │    Data       │
└─────────┴────────┴──────┴───────────────┘

Record Types:
- RecordFull   (1): Complete record in one fragment
- RecordFirst  (2): First fragment of multi-part record
- RecordMiddle (3): Middle fragment
- RecordLast   (4): Last fragment
```

**Entry Format:**
```
type(1) | keyLen(4) | key | valueLen(4) | value | timestamp(8) | ttl(8)
```

### 3. SSTable (Sorted String Table)

SSTables are immutable, sorted files that store key-value pairs on disk.

**Location:** `pkg/storage/sstable.go`

**File Format (SST3 - Version 3):**
```
┌─────────────────────────────────────────┐
│              Header (16 bytes)          │
├──────────┬─────────┬──────────┬─────────┤
│ Magic(4) │ Ver.(4) │ Block(4) │ Flags(4)│
├──────────┴─────────┴──────────┴─────────┤
│                                         │
│           Data Blocks (4KB each)        │
│    ┌─────────────────────────────┐      │
│    │ Entries (prefix compressed) │      │
│    │ Restart Array               │      │
│    │ CRC32 Checksum              │      │
│    └─────────────────────────────┘      │
│                                         │
├─────────────────────────────────────────┤
│           Bloom Filter                  │
├─────────────────────────────────────────┤
│           Meta Index                    │
├─────────────────────────────────────────┤
│           Block Index                   │
├─────────────────────────────────────────┤
│           Footer (48 bytes)             │
└─────────────────────────────────────────┘
```

**Key Features:**
- **Prefix compression**: Reduces space by sharing common key prefixes
- **Bloom filter**: Quickly eliminates negative lookups
- **Block cache**: LRU cache for frequently accessed blocks
- **Binary search**: O(log n) block lookup via index

### 4. Level Manager

Organizes SSTables into levels for efficient compaction and lookup.

**Location:** `pkg/storage/level_manager.go`

**Level Properties:**

| Level | Overlap | Size Limit | Description |
|-------|---------|------------|-------------|
| L0 | Yes | 4 files | Freshly flushed, may overlap |
| L1+ | No | Exponential | Sorted, non-overlapping |

### 5. Storage Engine

The main engine coordinates all components.

**Location:** `pkg/storage/engine.go`

```go
type Engine struct {
    memtable           *Memtable
    immutable          []*Memtable
    levelManager       *LevelManager
    compactionExecutor *CompactionExecutor
    walManager         *WALManager

    // Concurrency
    mu        sync.RWMutex   // Protects active ops
    flushMu   sync.Mutex     // Serializes flushes
    compactMu sync.Mutex     // Serializes compactions
}
```

## Write Path

1. **WAL Write**: Entry is appended to WAL for durability
2. **Memtable Insert**: Entry added to skip list
3. **Flush Check**: If memtable size >= threshold:
   - Freeze current memtable
   - Move to immutable list
   - Create new active memtable
   - Signal background flush worker

```go
// pkg/storage/engine.go:231-273
func (e *Engine) PutWithTimestamp(key, value []byte, timestamp int64) error {
    e.mu.Lock()
    defer e.mu.Unlock()

    // Write to WAL first
    entry := &WALEntry{Type: walEntryPut, Key: key, Value: value, Timestamp: timestamp}
    if err := e.walManager.Append(entry); err != nil {
        return fmt.Errorf("wal append: %w", err)
    }

    // Write to memtable
    if err := e.memtable.Put(key, value, timestamp); err != nil {
        return err
    }

    // Check if memtable should be flushed
    if e.memtable.ShouldFlush() {
        e.triggerFlush()
    }
    return nil
}
```

## Read Path

Reads search from newest to oldest data:

1. **Active Memtable**: Check in-memory buffer
2. **Immutable Memtables**: Check frozen memtables (newest first)
3. **Level 0 SSTables**: Check all L0 files (may overlap)
4. **Level 1+ SSTables**: Binary search in each level

```go
// pkg/storage/engine.go:276-325
func (e *Engine) Get(key []byte) ([]byte, error) {
    e.mu.RLock()
    defer e.mu.RUnlock()

    // Check active memtable
    if entry, found := e.memtable.Get(key); found {
        if entry.Tombstone || entry.IsExpired() {
            return nil, ErrKeyNotFound
        }
        return entry.Value, nil
    }

    // Check immutable memtables (newest first)
    for i := len(e.immutable) - 1; i >= 0; i-- {
        if entry, found := e.immutable[i].Get(key); found {
            // ... handle tombstones
        }
    }

    // Check SSTables via level manager
    entry, level, err := e.levelManager.Get(key)
    // ...
}
```

## Flush Process

The flush worker runs in the background:

```go
// pkg/storage/engine.go:416-445
func (e *Engine) flushWorker() {
    for {
        select {
        case mem := <-e.flushCh:
            if err := e.flushMemtable(mem); err != nil {
                log.Error("[STORAGE] Flush error: %v", err)
            }
            // Remove from immutable list on success
        case <-e.closeCh:
            return
        }
    }
}
```

**Flush Steps:**
1. Get entries from memtable
2. Create SSTable writer with prefix compression
3. Write all entries in sorted order
4. Add to Level 0 in level manager
5. Rotate WAL file

## Configuration

```go
type EngineConfig struct {
    Dir                  string              // Data directory
    MemtableSize         int64               // Flush threshold
    WALSyncMode          WALSyncMode         // Durability mode
    BlockCacheSize       int64               // Block cache size
    UsePrefixCompression bool                // Enable prefix compression
    CompactionStrategy   CompactionStrategyType
}
```

**Default Configuration:**
```go
func DefaultEngineConfig(dir string) *EngineConfig {
    return &EngineConfig{
        Dir:                  dir,
        MemtableSize:         64 * 1024 * 1024,   // 64MB
        WALSyncMode:          WALSyncPeriodic,
        BlockCacheSize:       128 * 1024 * 1024,  // 128MB
        UsePrefixCompression: true,
        CompactionStrategy:   LeveledCompaction,
    }
}
```

## Performance Characteristics

| Operation | Latency | Notes |
|-----------|---------|-------|
| Put (memtable) | ~100-500µs | Includes WAL write |
| Get (memtable hit) | <100µs | Best case |
| Get (L0 SSTable) | 1-10ms | Includes disk I/O |
| Get (L1+ SSTable) | 1-5ms | Optimized with bloom filter |
| Flush | 100-500ms | Background, depends on size |

## Recovery

On startup, the engine recovers state from WAL:

```go
// pkg/storage/engine.go:204-228
func (e *Engine) recover() error {
    entries, err := e.walManager.Recover()
    if err != nil {
        return err
    }

    for _, entry := range entries {
        switch entry.Type {
        case walEntryPut:
            e.memtable.Put(entry.Key, entry.Value, entry.Timestamp)
        case walEntryDel:
            e.memtable.Delete(entry.Key, entry.Timestamp)
        }
    }
    return nil
}
```

## Related Documentation

- [Skip List](skip-list.md) - Memtable data structure
- [Bloom Filters](bloom-filters.md) - Probabilistic membership testing
- [Prefix Compression](prefix-compression.md) - SSTable space optimization
- [Compaction Strategies](compaction-strategies.md) - Background maintenance

## References

- [LevelDB Implementation Notes](https://github.com/google/leveldb/blob/main/doc/impl.md)
- [RocksDB Wiki](https://github.com/facebook/rocksdb/wiki)
- Patrick O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)", 1996
