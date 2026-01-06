# Skip List

This document describes the skip list data structure used for the in-memory memtable in the kvstore storage engine.

## Overview

A skip list is a probabilistic data structure that allows O(log n) search, insert, and delete operations. It's simpler to implement than balanced trees while providing similar performance guarantees.

**Location:** `pkg/storage/memtable.go`

## Why Skip List?

| Feature | Skip List | Red-Black Tree | Hash Table |
|---------|-----------|----------------|------------|
| Search | O(log n) | O(log n) | O(1) avg |
| Insert | O(log n) | O(log n) | O(1) avg |
| Delete | O(log n) | O(log n) | O(1) avg |
| Range scan | O(log n + k) | O(log n + k) | O(n) |
| Ordered iteration | Yes | Yes | No |
| Implementation | Simple | Complex | Simple |
| Concurrent access | Easy | Hard | Medium |

**Skip list wins** for kvstore because:
1. Range queries need ordered data
2. Simpler concurrent implementation
3. Good cache locality for sequential access

## Structure

```
Level 3:  HEAD ─────────────────────────────────────→ 50 ────────→ NIL
Level 2:  HEAD ─────────→ 20 ────────────────────────→ 50 ────────→ NIL
Level 1:  HEAD ───→ 10 ──→ 20 ──→ 30 ───────────────→ 50 ────────→ NIL
Level 0:  HEAD → 5 → 10 → 20 → 25 → 30 → 35 → 40 → 50 → 55 → 60 → NIL
                ↑                                          ↑
            All elements at Level 0                   Higher levels skip

Search for 35:
1. Start at HEAD, Level 3
2. 50 > 35, go down to Level 2
3. 50 > 35, go down to Level 1
4. 30 < 35, move right
5. 50 > 35, go down to Level 0
6. 35 found!
```

## Implementation

### Node Structure

```go
// pkg/storage/memtable.go:25-35
type skipListNode struct {
    key       []byte
    entry     *Entry
    forward   []*skipListNode  // Links at each level
    level     int              // Current node level
}
```

### Skip List

```go
// pkg/storage/memtable.go:40-55
const (
    MaxLevel    = 32      // Maximum levels
    Probability = 0.25    // P(level i+1 | level i)
)

type SkipList struct {
    head  *skipListNode
    level int           // Current max level
    size  int           // Number of elements
    mu    sync.RWMutex
}
```

### Random Level Generation

```go
// pkg/storage/memtable.go:65-75
func randomLevel() int {
    level := 1
    for level < MaxLevel && rand.Float64() < Probability {
        level++
    }
    return level
}
```

**Probability distribution**:
- Level 1: 75% of nodes
- Level 2: 18.75% of nodes
- Level 3: 4.69% of nodes
- Level 4: 1.17% of nodes
- ...

### Insert Operation

```go
// pkg/storage/memtable.go:80-125
func (sl *SkipList) Insert(key []byte, entry *Entry) {
    sl.mu.Lock()
    defer sl.mu.Unlock()

    // Track nodes at each level for update
    update := make([]*skipListNode, MaxLevel)
    current := sl.head

    // Find insert position from top level down
    for i := sl.level - 1; i >= 0; i-- {
        for current.forward[i] != nil &&
            bytes.Compare(current.forward[i].key, key) < 0 {
            current = current.forward[i]
        }
        update[i] = current
    }

    // Check if key exists
    current = current.forward[0]
    if current != nil && bytes.Equal(current.key, key) {
        // Update existing entry
        current.entry = entry
        return
    }

    // Generate random level for new node
    newLevel := randomLevel()
    if newLevel > sl.level {
        for i := sl.level; i < newLevel; i++ {
            update[i] = sl.head
        }
        sl.level = newLevel
    }

    // Create new node
    node := &skipListNode{
        key:     key,
        entry:   entry,
        forward: make([]*skipListNode, newLevel),
        level:   newLevel,
    }

    // Insert at each level
    for i := 0; i < newLevel; i++ {
        node.forward[i] = update[i].forward[i]
        update[i].forward[i] = node
    }

    sl.size++
}
```

### Search Operation

```go
// pkg/storage/memtable.go:130-155
func (sl *SkipList) Search(key []byte) (*Entry, bool) {
    sl.mu.RLock()
    defer sl.mu.RUnlock()

    current := sl.head

    // Descend through levels
    for i := sl.level - 1; i >= 0; i-- {
        for current.forward[i] != nil &&
            bytes.Compare(current.forward[i].key, key) < 0 {
            current = current.forward[i]
        }
    }

    // Check bottom level
    current = current.forward[0]
    if current != nil && bytes.Equal(current.key, key) {
        return current.entry, true
    }

    return nil, false
}
```

### Delete Operation

```go
// pkg/storage/memtable.go:160-195
func (sl *SkipList) Delete(key []byte) bool {
    sl.mu.Lock()
    defer sl.mu.Unlock()

    update := make([]*skipListNode, MaxLevel)
    current := sl.head

    // Find node to delete
    for i := sl.level - 1; i >= 0; i-- {
        for current.forward[i] != nil &&
            bytes.Compare(current.forward[i].key, key) < 0 {
            current = current.forward[i]
        }
        update[i] = current
    }

    current = current.forward[0]
    if current == nil || !bytes.Equal(current.key, key) {
        return false // Key not found
    }

    // Remove from all levels
    for i := 0; i < sl.level; i++ {
        if update[i].forward[i] != current {
            break
        }
        update[i].forward[i] = current.forward[i]
    }

    // Reduce level if needed
    for sl.level > 1 && sl.head.forward[sl.level-1] == nil {
        sl.level--
    }

    sl.size--
    return true
}
```

### Range Iteration

```go
// pkg/storage/memtable.go:200-235
type SkipListIterator struct {
    current *skipListNode
    sl      *SkipList
}

func (sl *SkipList) NewIterator() *SkipListIterator {
    sl.mu.RLock()
    return &SkipListIterator{
        current: sl.head,
        sl:      sl,
    }
}

func (it *SkipListIterator) SeekToFirst() {
    it.current = it.sl.head.forward[0]
}

func (it *SkipListIterator) Seek(key []byte) {
    current := it.sl.head
    for i := it.sl.level - 1; i >= 0; i-- {
        for current.forward[i] != nil &&
            bytes.Compare(current.forward[i].key, key) < 0 {
            current = current.forward[i]
        }
    }
    it.current = current.forward[0]
}

func (it *SkipListIterator) Next() bool {
    if it.current == nil {
        return false
    }
    it.current = it.current.forward[0]
    return it.current != nil
}

func (it *SkipListIterator) Entry() *Entry {
    if it.current == nil {
        return nil
    }
    return it.current.entry
}

func (it *SkipListIterator) Close() {
    it.sl.mu.RUnlock()
}
```

## Memtable Integration

### Structure

```go
// pkg/storage/memtable.go:250-265
type Memtable struct {
    id       uint64
    skipList *SkipList
    maxSize  int64
    size     int64
    frozen   atomic.Bool
    bloom    *BloomFilter
    mu       sync.RWMutex
}
```

### Put Operation

```go
// pkg/storage/memtable.go:280-310
func (m *Memtable) Put(key, value []byte, timestamp int64) error {
    if m.frozen.Load() {
        return ErrMemtableFrozen
    }

    m.mu.Lock()
    defer m.mu.Unlock()

    entry := &Entry{
        Key:       key,
        Value:     value,
        Timestamp: timestamp,
    }

    // Check if key exists for size calculation
    oldEntry, exists := m.skipList.Search(key)
    if exists {
        m.size -= int64(len(oldEntry.Value))
    }

    m.skipList.Insert(key, entry)
    m.size += int64(len(key) + len(value))

    // Update bloom filter
    if m.bloom != nil {
        m.bloom.Add(key)
    }

    return nil
}
```

### Get Operation

```go
// pkg/storage/memtable.go:315-340
func (m *Memtable) Get(key []byte) (*Entry, bool) {
    m.mu.RLock()
    defer m.mu.RUnlock()

    // Optional bloom filter check
    if m.bloom != nil && !m.bloom.Contains(key) {
        return nil, false
    }

    entry, found := m.skipList.Search(key)
    if !found {
        return nil, false
    }

    // Check tombstone
    if entry.Tombstone {
        return nil, false
    }

    // Check expiration
    if entry.IsExpired() {
        return nil, false
    }

    return entry, true
}
```

### Flush Check

```go
// pkg/storage/memtable.go:350-355
func (m *Memtable) ShouldFlush() bool {
    m.mu.RLock()
    defer m.mu.RUnlock()
    return m.size >= m.maxSize
}
```

## Performance Analysis

### Time Complexity

| Operation | Average | Worst Case |
|-----------|---------|------------|
| Search | O(log n) | O(n) |
| Insert | O(log n) | O(n) |
| Delete | O(log n) | O(n) |
| Range(k) | O(log n + k) | O(n + k) |

**Note**: Worst case is extremely unlikely due to random level generation.

### Space Complexity

Average space per node: `node_size * (1 + 1/3 + 1/9 + ...) ≈ node_size * 1.5`

For n nodes: O(n) space

### Expected Levels

With P=0.25 and n elements:
- Expected max level: log₄(n)
- 1,000 elements: ~5 levels
- 1,000,000 elements: ~10 levels

## Configuration

From `config/config.go`:

```go
MemtableSize: 64 * 1024 * 1024,  // 64MB default
```

By profile:
- **Balanced**: 64MB
- **High-Throughput**: 256MB (fewer flushes)
- **Strong-Consistency**: 32MB (faster durability)

## Concurrency

The implementation uses `sync.RWMutex`:
- Multiple readers can access concurrently
- Writers have exclusive access
- Range iterators hold read lock during iteration

**Lock-free alternatives** (future enhancement):
- Use atomic operations for forward pointers
- CAS-based insert/delete
- Epoch-based memory reclamation

## Related Documentation

- [LSM-Tree Storage](lsm-tree-storage.md) - Memtable's role in storage
- [Bloom Filters](bloom-filters.md) - Optional memtable bloom filter

## References

- Pugh, "Skip Lists: A Probabilistic Alternative to Balanced Trees", 1990
- Herlihy et al., "A Provably Correct Scalable Concurrent Skip List", 2006
- LevelDB SkipList: https://github.com/google/leveldb/blob/main/db/skiplist.h
