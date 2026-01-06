# Advanced Storage Engine Features

This document describes the advanced features added to the storage engine, inspired by production-quality implementations like RocksDB and LevelDB.

## Table of Contents

1. [Level Manager](#level-manager)
2. [Compaction Strategies](#compaction-strategies)
3. [Prefix Compression](#prefix-compression)
4. [WAL Fragmentation](#wal-fragmentation)
5. [Usage Examples](#usage-examples)

---

## Level Manager

The Level Manager provides a multi-level architecture for organizing SSTables, similar to LevelDB and RocksDB.

### Key Concepts

- **Level 0 (L0)**: Contains freshly flushed memtables. Files in L0 may have overlapping key ranges.
- **Level 1+ (L1, L2, ...)**: Contains compacted SSTables with non-overlapping key ranges within each level.
- **Level Multiplier**: Each level is typically 10x larger than the previous level.

### Benefits

1. **Better Read Performance**: Non-overlapping files in L1+ allow for efficient binary search.
2. **Controlled Write Amplification**: Compaction moves data through levels incrementally.
3. **Space Efficiency**: Older versions of keys are garbage collected during compaction.

### API

```go
// Create level manager
config := DefaultCompactionConfig()
cache := NewBlockCache(128 * 1024 * 1024)
lm := NewLevelManager(dir, config, cache)

// Add SSTable to a level
lm.AddSSTable(0, reader)

// Query level information
infos := lm.GetLevelInfo()
for _, info := range infos {
    fmt.Printf("L%d: %d files, %s\n", info.Level, info.FileCount, info.TotalSize)
}

// Find overlapping SSTables for compaction
overlapping := lm.GetOverlappingSSTables(1, []byte("a"), []byte("z"))
```

---

## Compaction Strategies

Four compaction strategies are available, each optimized for different workloads:

### 1. Leveled Compaction (Default)

Best for: **Read-heavy workloads** with good space efficiency.

```go
config := DefaultCompactionConfig()
config.Strategy = LeveledCompaction
config.Level0FileNumTrigger = 4     // Trigger compaction when L0 has 4 files
config.MaxBytesForLevelBase = 256 * 1024 * 1024  // L1 = 256MB
config.MaxBytesForLevelMultiplier = 10           // Each level is 10x larger
```

**Characteristics:**
- Maintains sorted, non-overlapping files in L1+
- Low space amplification (typically 1.1x)
- Higher write amplification compared to other strategies
- Consistent read latency

### 2. Size-Tiered Compaction

Best for: **Write-heavy workloads** with fewer reads.

```go
config := DefaultCompactionConfig()
config.Strategy = SizeTieredCompaction
config.MinMergeWidth = 4    // Minimum files to merge
config.MaxMergeWidth = 32   // Maximum files to merge
config.SizeRatio = 1.2      // Group files within 20% size difference
```

**Characteristics:**
- Groups files by similar size
- Lower write amplification
- Higher space amplification (can be 2-3x)
- Variable read latency

### 3. Universal Compaction

Best for: **Write-heavy workloads** with space constraints.

```go
config := DefaultCompactionConfig()
config.Strategy = UniversalCompaction
config.MaxSizeAmplificationPercent = 200  // Trigger when space amp exceeds 200%
config.MaxSortedRuns = 10                  // Max number of sorted runs
```

**Characteristics:**
- Controls space amplification explicitly
- Write-optimized
- Merges all files when space amplification is too high
- Good balance between write and space amplification

### 4. FIFO Compaction

Best for: **Time-series data** with TTL.

```go
config := DefaultCompactionConfig()
config.Strategy = FIFOCompaction
config.TTL = 24 * time.Hour             // Delete files older than 24 hours
config.MaxTableFilesSizeFIFO = 10 * 1024 * 1024 * 1024  // 10GB max total size
```

**Characteristics:**
- No actual compaction (just deletion)
- Oldest files are deleted first
- Zero write amplification
- Best for append-only, time-series workloads

---

## Prefix Compression

Prefix compression reduces SSTable size by storing shared prefixes only once.

### How It Works

Keys in an SSTable block share prefixes with previous keys. Instead of storing full keys:

```
user:001:name -> value1
user:001:email -> value2
user:002:name -> value3
```

We store:
```
[shared=0, nonshared=14] user:001:name -> value1
[shared=9, nonshared=5]  email -> value2    (shares "user:001:" with previous)
[shared=5, nonshared=9]  002:name -> value3 (shares "user:" with previous)
```

### Restart Points

Every 16 keys (configurable), a "restart point" stores the full key to allow random access.

### Usage

```go
// Creating SSTable with prefix compression
writer, _ := NewSSTableWriterWithCompression(path, 4096, 1000, true)  // true = enable prefix compression

// Block builder for custom use
bb := NewPrefixBlockBuilder()
bb.Add(&Entry{Key: []byte("user:001:name"), Value: []byte("Alice"), Timestamp: 1})
bb.Add(&Entry{Key: []byte("user:001:email"), Value: []byte("alice@example.com"), Timestamp: 2})
data := bb.Finish()

// Reading prefix-compressed blocks
reader, _ := NewPrefixBlockReader(data)
entry, _ := reader.Get([]byte("user:001:name"))
```

### Space Savings

With keys that share common prefixes (like `user:ID:field`), prefix compression typically reduces SSTable size by 20-50%.

---

## WAL Fragmentation

WAL fragmentation allows storing large records that span multiple 32KB blocks.

### Why It's Needed

Without fragmentation, a single WAL record must fit in one block (32KB). Large values would fail to write.

### Record Types

```
RecordFull   = 1  // Complete record in one fragment
RecordFirst  = 2  // First fragment of multi-part record
RecordMiddle = 3  // Middle fragment
RecordLast   = 4  // Last fragment
```

### Format

Each fragment has a 7-byte header:
```
[CRC (4 bytes)][Length (2 bytes)][Type (1 byte)][Data...]
```

### Usage

```go
// Create WAL writer
writer, _ := NewWALWriter(path, WALSyncAlways)

// Write records of any size (automatically fragmented if needed)
largeData := make([]byte, 100*1024)  // 100KB record
writer.AddRecord(largeData)
writer.Close()

// Read back (automatically reassembles fragments)
reader, _ := NewWALReader(path)
record, _ := reader.ReadRecord()  // Gets complete 100KB record
```

---

## Usage Examples

### Basic Engine Usage

```go
// Create engine with all features
config := DefaultEngineConfig("/data/mydb")
config.UsePrefixCompression = true
config.CompactionStrategy = LeveledCompaction
config.MemtableSize = 64 * 1024 * 1024  // 64MB memtable

engine, err := NewEngine(config)
if err != nil {
    log.Fatal(err)
}
defer engine.Close()

// Write data
engine.Put([]byte("user:001:name"), []byte("Alice"))
engine.Put([]byte("user:001:email"), []byte("alice@example.com"))

// Read data
value, err := engine.Get([]byte("user:001:name"))

// Range query
entries, _ := engine.Range([]byte("user:001:"), []byte("user:002:"))

// Force compaction
engine.ForceCompact()

// Print statistics
engine.PrintStats()
```

### Custom Compaction Configuration

```go
// For a write-heavy time-series workload
config := DefaultEngineConfig("/data/timeseries")
config.CompactionStrategy = FIFOCompaction

// Create custom compaction config
compactionCfg := DefaultCompactionConfig()
compactionCfg.Strategy = FIFOCompaction
compactionCfg.TTL = 7 * 24 * time.Hour  // Keep data for 7 days
compactionCfg.MaxTableFilesSizeFIFO = 100 * 1024 * 1024 * 1024  // 100GB
```

### Monitoring Level Information

```go
stats := engine.Stats()
for _, level := range stats.LevelInfo {
    if level.FileCount > 0 {
        fmt.Printf("Level %d: %d files, %s, score=%.2f\n",
            level.Level, level.FileCount, 
            formatBytes(level.TotalSize), level.Score)
    }
}

// Compaction statistics
if stats.CompactionStats != nil {
    fmt.Printf("Compactions: %d total (%d L0, %d LN)\n",
        stats.CompactionStats.CompactionsRun,
        stats.CompactionStats.Level0Compactions,
        stats.CompactionStats.LevelNCompactions)
}
```

---

## Performance Characteristics

| Feature | Read Latency | Write Latency | Space Amplification | Write Amplification |
|---------|--------------|---------------|---------------------|---------------------|
| Leveled Compaction | Low | Medium | Low (1.1x) | High (10-30x) |
| Size-Tiered | Medium | Low | High (2-3x) | Low (4-8x) |
| Universal | Medium | Low | Controlled | Medium (8-15x) |
| FIFO | Low | Very Low | None | None |
| Prefix Compression | +5-10% | +5-10% | -20-50% | N/A |

---

## Files

1. `level_manager.go` - Multi-level SSTable management
2. `compaction.go` - Four compaction strategies
3. `prefix_compression.go` - Prefix-compressed block builder/reader
4. `wal.go` - WAL with record fragmentation support for large records
5. `sstable.go` - SSTable with optional prefix compression
6. `engine.go` - Storage engine using all features
7. `advanced_features_test.go` - Comprehensive tests
