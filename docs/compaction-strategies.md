# Compaction Strategies

This document describes the compaction strategies implemented in the kvstore storage engine.

## Overview

Compaction is a background process that merges and reorganizes SSTables to:
- Reclaim space from deleted/expired entries
- Reduce read amplification (fewer files to search)
- Maintain sorted order across levels

**Location:** `pkg/storage/compaction.go`

## Available Strategies

| Strategy | Best For | Write Amp | Read Amp | Space Amp |
|----------|----------|-----------|----------|-----------|
| Leveled | Read-heavy, point lookups | High | Low | Low |
| Size-Tiered | Write-heavy, bulk loads | Low | High | High |
| Universal | Mixed workloads | Medium | Medium | Medium |
| FIFO | Time-series, TTL data | None | High | Low |

## Leveled Compaction

The default strategy, inspired by LevelDB/RocksDB. Organizes SSTables into levels with exponentially increasing size limits.

### How It Works

```
Level 0: [sst1] [sst2] [sst3] [sst4]    ← May overlap
         ↓ compaction triggered
Level 1: [sst5-merged]                   ← Non-overlapping
         ↓ when L1 exceeds size limit
Level 2: [sst6] [sst7] [sst8]           ← 10x larger than L1
         ↓
Level N: ...
```

### Triggers

1. **L0 File Count**: Compact when L0 files >= `Level0FileNumTrigger` (default: 4)
2. **Level Score**: Compact when `level_size / max_size >= 1.0`

```go
// pkg/storage/compaction.go:186-196
func (s *LeveledStrategy) levelScore(lm *LevelManager, level int) float64 {
    if level == 0 {
        return float64(lm.LevelFileCount(0)) / float64(s.config.Level0FileNumTrigger)
    }
    maxBytes := s.maxBytesForLevel(level)
    return float64(lm.LevelSize(level)) / float64(maxBytes)
}
```

### Size Calculation

Each level's max size is calculated as:
```
L1: MaxBytesForLevelBase (256MB default)
L2: L1 * MaxBytesForLevelMultiplier (2.56GB with 10x multiplier)
L3: L2 * MaxBytesForLevelMultiplier (25.6GB)
...
```

### L0 Compaction Process

1. Collect all non-compacting L0 files
2. Determine key range (smallest to largest key)
3. Find overlapping L1 files in that range
4. Merge all inputs into new L1 file(s)

```go
// pkg/storage/compaction.go:234-271
func (s *LeveledStrategy) pickL0Compaction(lm *LevelManager) *CompactionTask {
    l0Files := lm.GetLevel(0)
    var inputs []SSTableReaderInterface
    var smallest, largest []byte

    for _, sst := range l0Files {
        if lm.IsCompacting(sst) {
            continue
        }
        inputs = append(inputs, sst)
        // Track key range...
    }

    // Find overlapping L1 files
    l1Overlapping := lm.GetOverlappingSSTables(1, smallest, largest)
    inputs = append(inputs, l1Overlapping...)

    return &CompactionTask{
        Level:       0,
        TargetLevel: 1,
        Inputs:      inputs,
    }
}
```

### Configuration

```go
Level0FileNumTrigger:        4,    // Trigger L0 compaction
Level0SlowdownTrigger:       8,    // Slow down writes
Level0StopTrigger:           12,   // Stop writes
MaxBytesForLevelBase:        256 * 1024 * 1024,  // 256MB for L1
MaxBytesForLevelMultiplier:  10,   // Each level 10x larger
TargetFileSizeBase:          64 * 1024 * 1024,   // 64MB per file
```

### Trade-offs

**Pros:**
- Low read amplification (fewer files to check)
- Low space amplification (quick garbage collection)
- Predictable performance

**Cons:**
- High write amplification (data rewritten multiple times)
- CPU-intensive during compaction

---

## Size-Tiered Compaction

Groups SSTables by size and merges similar-sized files together. Used by Apache Cassandra.

### How It Works

```
Bucket 1 (small):   [1MB] [1.1MB] [0.9MB] [1.2MB]
                    ↓ merge when >= MinMergeWidth
                    [4.2MB]

Bucket 2 (medium):  [10MB] [12MB] [11MB]
                    ↓ merge
                    [33MB]

Bucket 3 (large):   [100MB] [110MB]
                    ↓ merge
                    [210MB]
```

### Grouping Algorithm

Files are grouped by size ratio:

```go
// pkg/storage/compaction.go:333-370
func (s *SizeTieredStrategy) groupBySize(ssts []SSTableReaderInterface) [][]SSTableReaderInterface {
    // Sort by size
    sort.Slice(sorted, func(i, j int) bool {
        return sorted[i].Stats().Size < sorted[j].Stats().Size
    })

    var buckets [][]SSTableReaderInterface
    for _, sst := range sorted {
        size := sst.Stats().Size
        if float64(size) <= float64(bucketMinSize)*s.config.SizeRatio {
            currentBucket = append(currentBucket, sst)
        } else {
            // Start new bucket
        }
    }
    return buckets
}
```

### Triggers

Compact when any size bucket has >= `MinMergeWidth` files (default: 4)

### Configuration

```go
MinMergeWidth:  4,     // Min files to merge
MaxMergeWidth:  32,    // Max files per compaction
SizeRatio:      1.2,   // Files within 20% are grouped together
```

### Trade-offs

**Pros:**
- Low write amplification (each byte written ~2-3 times)
- Simple implementation
- Good for write-heavy workloads

**Cons:**
- High read amplification (many files to check)
- High space amplification (duplicates persist longer)
- Unpredictable compaction sizes

---

## Universal Compaction

A hybrid strategy that balances read/write/space amplification. Maintains a single sequence of sorted runs.

### How It Works

```
Sorted runs (oldest to newest):
[R1: 100MB] [R2: 50MB] [R3: 25MB] [R4: 10MB] [R5: 5MB]

Compaction triggers:
1. Too many sorted runs
2. Space amplification too high
3. Adjacent runs have similar sizes
```

### Triggers

1. **Sorted Run Count**: More than `MaxSortedRuns` files
2. **Space Amplification**: `(total_size - largest_size) / largest_size > threshold`

```go
// pkg/storage/compaction.go:443-462
func (s *UniversalStrategy) spaceAmplification(ssts []SSTableReaderInterface) int {
    var totalSize, largestSize int64
    for _, sst := range ssts {
        size := sst.Stats().Size
        totalSize += size
        if size > largestSize {
            largestSize = size
        }
    }
    return int((totalSize - largestSize) * 100 / largestSize)
}
```

### Compaction Strategies

1. **Space Amplification Reduction**: Merge all files when space amp exceeds threshold
2. **Size Ratio Compaction**: Merge adjacent files with similar sizes
3. **Sorted Run Reduction**: Merge oldest files when run count too high

```go
// pkg/storage/compaction.go:484-541
func (s *UniversalStrategy) PickCompaction(lm *LevelManager) *CompactionTask {
    // Strategy 1: Full compaction if space amp too high
    if s.spaceAmplification(available) > s.config.MaxSizeAmplificationPercent {
        return &CompactionTask{Inputs: available}
    }

    // Strategy 2: Size ratio compaction
    for i := 0; i < len(available)-1; i++ {
        ratio := float64(nextSize) / float64(currentSize)
        if ratio <= s.config.SizeRatio {
            inputs = append(inputs, available[i+1])
        }
    }

    // Strategy 3: Compact oldest files
    if len(available) >= maxRuns {
        return &CompactionTask{Inputs: available[:s.config.MinMergeWidth]}
    }
}
```

### Configuration

```go
MaxSizeAmplificationPercent: 200,  // Trigger full compaction at 200%
SizeRatio:                   1.2,  // Group files within 20%
MinMergeWidth:               4,    // Min files to merge
MaxMergeWidth:               32,   // Max files per compaction
```

### Trade-offs

**Pros:**
- Flexible trade-off between write/read/space amplification
- Good for mixed workloads
- Controllable space amplification

**Cons:**
- More complex tuning
- Can have large compactions

---

## FIFO Compaction

The simplest strategy - treats SSTables as a queue and deletes oldest files. Ideal for time-series data.

### How It Works

```
Time →
[oldest.sst] [older.sst] [recent.sst] [newest.sst]
     ↓ delete when TTL expires or size limit exceeded
[older.sst] [recent.sst] [newest.sst] [new.sst]
```

### Triggers

1. **TTL Expiration**: Delete files older than `TTL`
2. **Size Limit**: Delete oldest files when total size exceeds `MaxTableFilesSizeFIFO`

```go
// pkg/storage/compaction.go:562-583
func (s *FIFOStrategy) ShouldTriggerCompaction(lm *LevelManager) bool {
    // Check total size limit
    if lm.TotalSize() > s.config.MaxTableFilesSizeFIFO {
        return true
    }

    // Check TTL if configured
    if s.config.TTL > 0 {
        for _, sst := range allSSTs {
            createdAt := time.Unix(0, stats.MinTS)
            if createdAt.Add(s.config.TTL).Before(now) {
                return true
            }
        }
    }
    return false
}
```

### Deletion Process

FIFO doesn't merge files - it simply deletes them:

```go
// pkg/storage/compaction.go:799-813
func (ce *CompactionExecutor) executeFIFODeletion(task *CompactionTask) error {
    for _, sst := range task.Inputs {
        level := ce.findSSTableLevel(sst)
        ce.levelManager.RemoveSSTable(level, sst)
        sst.Close()
        os.Remove(sst.Path())
    }
    return nil
}
```

### Configuration

```go
TTL:                   0,           // Time-to-live (0 = disabled)
MaxTableFilesSizeFIFO: 1 << 30,     // 1GB max total size
```

### Trade-offs

**Pros:**
- Zero write amplification (no merging)
- Predictable disk usage
- Fast deletion

**Cons:**
- No garbage collection within files
- High read amplification
- Only suitable for append-only workloads

---

## Compaction Executor

The `CompactionExecutor` runs compaction in the background:

```go
// pkg/storage/compaction.go:648-665
type CompactionExecutor struct {
    levelManager *LevelManager
    strategy     CompactionStrategy
    running      atomic.Bool
    stopCh       chan struct{}
}
```

### Background Loop

Checks for compaction every 100ms:

```go
// pkg/storage/compaction.go:687-701
func (ce *CompactionExecutor) runCompactionLoop() {
    ticker := time.NewTicker(100 * time.Millisecond)
    for {
        select {
        case <-ce.stopCh:
            return
        case <-ticker.C:
            ce.maybeRunCompaction()
        }
    }
}
```

### Merge Process

1. Create iterators for all input SSTables
2. Use merge iterator to combine sorted streams
3. Skip tombstones at bottom level
4. Skip expired entries
5. Write to new SSTable(s)

```go
// pkg/storage/compaction.go:815-928
func (ce *CompactionExecutor) mergeInputs(task *CompactionTask) ([]SSTableReaderInterface, error) {
    mergeIter := newMergeIterator(iters)

    for mergeIter.Next() {
        entry := mergeIter.Entry()

        // Skip tombstones at bottom level
        if entry.Tombstone && task.TargetLevel == maxLevel {
            continue
        }

        // Skip expired entries
        if entry.IsExpired() {
            continue
        }

        currentEntries = append(currentEntries, entry)
    }
    // Write new SSTable(s)...
}
```

---

## Choosing a Strategy

### Decision Matrix

| Workload | Recommended | Reason |
|----------|-------------|--------|
| Read-heavy OLTP | Leveled | Low read amplification |
| Write-heavy logging | Size-Tiered | Low write amplification |
| Mixed OLAP/OLTP | Universal | Balanced trade-offs |
| Time-series/IoT | FIFO | Simple TTL-based cleanup |
| Bulk data loading | Size-Tiered | Minimal compaction overhead |

### Configuration by Profile

From `config/config.go`:

```go
// Balanced (default)
CompactionStrategy: LeveledCompaction

// High-Throughput
CompactionStrategy: SizeTieredCompaction  // Less compaction overhead

// Strong-Consistency
CompactionStrategy: LeveledCompaction     // Predictable read latency
```

---

## Monitoring

### Compaction Stats

```go
type CompactionStats struct {
    CompactionsRun       uint64  // Total compactions
    BytesCompacted       uint64  // Input bytes processed
    BytesWritten         uint64  // Output bytes written
    FilesCompacted       uint64  // Input files merged
    FilesCreated         uint64  // Output files created
    CompactionTimeMs     uint64  // Total compaction time
    Level0Compactions    uint64  // L0 → L1 compactions
    LevelNCompactions    uint64  // L(N) → L(N+1) compactions
    TTLCompactions       uint64  // FIFO deletions
}
```

### Key Metrics

- **Write Amplification** = `BytesWritten / BytesIngested`
- **Read Amplification** = `Files Checked / Queries`
- **Space Amplification** = `Total Size / Logical Size`

---

## Related Documentation

- [LSM-Tree Storage](lsm-tree-storage.md) - Storage engine overview
- [Bloom Filters](bloom-filters.md) - Reduces read amplification

## References

- [RocksDB Compaction](https://github.com/facebook/rocksdb/wiki/Compaction)
- [Cassandra Compaction Strategies](https://cassandra.apache.org/doc/latest/cassandra/operating/compaction/)
- "Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores", SIGMOD 2018
