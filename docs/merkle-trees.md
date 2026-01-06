# Merkle Trees for Anti-Entropy

This document describes the Merkle tree implementation used for anti-entropy synchronization between replicas in the kvstore system.

## Overview

Merkle trees (hash trees) enable efficient detection of data divergence between replicas. By comparing root hashes, nodes can quickly determine if their data is identical. If not, they can traverse the tree to identify exactly which portions differ, minimizing data transfer.

**Location:** `pkg/antientropy/merkle.go`

## Key Benefits

- **Efficient comparison**: O(1) to detect differences (compare root hashes)
- **Minimal transfer**: Only sync divergent portions
- **Scalable**: O(log n) to locate differences
- **Bandwidth-friendly**: Exchange hashes instead of data

## Tree Structure

```
                    ┌─────────────┐
                    │  Root Hash  │  ← Compare this first
                    │   (Level 3) │
                    └──────┬──────┘
                           │
              ┌────────────┴────────────┐
              │                         │
        ┌─────┴─────┐             ┌─────┴─────┐
        │  Hash 0-1 │             │  Hash 2-3 │
        │ (Level 2) │             │ (Level 2) │
        └─────┬─────┘             └─────┬─────┘
              │                         │
       ┌──────┴──────┐           ┌──────┴──────┐
       │             │           │             │
   ┌───┴───┐     ┌───┴───┐   ┌───┴───┐     ┌───┴───┐
   │ Leaf 0│     │ Leaf 1│   │ Leaf 2│     │ Leaf 3│
   │Bucket │     │Bucket │   │Bucket │     │Bucket │
   └───────┘     └───────┘   └───────┘     └───────┘
       │             │           │             │
   [keys...]     [keys...]   [keys...]     [keys...]
```

## Implementation

### Merkle Node

```go
// pkg/antientropy/merkle.go:39-50
type MerkleNode struct {
    Hash     Hash        `json:"hash"`           // SHA256 hash
    Level    int         `json:"level"`          // Tree depth
    Index    int         `json:"index"`          // Position at level
    StartKey []byte      `json:"start_key"`      // Key range start
    EndKey   []byte      `json:"end_key"`        // Key range end
    Left     *MerkleNode `json:"-"`              // Left child
    Right    *MerkleNode `json:"-"`              // Right child
    IsLeaf   bool        `json:"is_leaf"`        // Leaf node flag
    KeyCount int         `json:"key_count"`      // Keys in this bucket
}
```

### Merkle Tree

```go
// pkg/antientropy/merkle.go:52-60
type MerkleTree struct {
    root          *MerkleNode
    leaves        []*MerkleNode
    buckets       int        // Number of leaf buckets (power of 2)
    keyRangeStart []byte     // Optional key range
    keyRangeEnd   []byte
    mu            sync.RWMutex
}
```

### Configuration

```go
// pkg/antientropy/merkle.go:62-78
type MerkleTreeConfig struct {
    Buckets       int    // Leaf buckets (power of 2, default 1024)
    KeyRangeStart []byte // Optional range start
    KeyRangeEnd   []byte // Optional range end
}

func DefaultMerkleTreeConfig() MerkleTreeConfig {
    return MerkleTreeConfig{
        Buckets:       1024,
        KeyRangeStart: nil,
        KeyRangeEnd:   nil,
    }
}
```

## Tree Construction

### Building from Leaves

```go
// pkg/antientropy/merkle.go:134-166
func (mt *MerkleTree) buildTree() {
    if len(mt.leaves) == 0 {
        return
    }

    // Build bottom-up
    currentLevel := make([]*MerkleNode, len(mt.leaves))
    copy(currentLevel, mt.leaves)

    level := 1
    for len(currentLevel) > 1 {
        nextLevel := make([]*MerkleNode, (len(currentLevel)+1)/2)

        for i := 0; i < len(currentLevel); i += 2 {
            node := &MerkleNode{
                Level: level,
                Index: i / 2,
                Left:  currentLevel[i],
            }

            if i+1 < len(currentLevel) {
                node.Right = currentLevel[i+1]
            }

            nextLevel[i/2] = node
        }

        currentLevel = nextLevel
        level++
    }

    mt.root = currentLevel[0]
}
```

### Bucket Assignment

Keys are assigned to buckets using their hash:

```go
// pkg/antientropy/merkle.go:196-202
func (mt *MerkleTree) getBucket(key []byte) int {
    h := sha256.Sum256(key)
    // Use first 4 bytes as bucket selector
    bucket := int(binary.BigEndian.Uint32(h[:4])) % mt.buckets
    return bucket
}
```

### Updating Leaves

```go
// pkg/antientropy/merkle.go:204-234
func (mt *MerkleTree) updateLeaf(bucket int, entries []KeyValue) {
    leaf := mt.leaves[bucket]

    // Sort entries for deterministic hashing
    sort.Slice(entries, func(i, j int) bool {
        return bytes.Compare(entries[i].Key, entries[j].Key) < 0
    })

    // Compute hash of all entries
    h := sha256.New()
    for _, kv := range entries {
        h.Write(kv.Key)
        h.Write(kv.Value)
        ts := make([]byte, 8)
        binary.BigEndian.PutUint64(ts, uint64(kv.Timestamp))
        h.Write(ts)
    }

    copy(leaf.Hash[:], h.Sum(nil))
    leaf.KeyCount = len(entries)
}
```

### Rebuilding Hashes

```go
// pkg/antientropy/merkle.go:244-264
func (mt *MerkleTree) computeHash(node *MerkleNode) Hash {
    if node.IsLeaf {
        return node.Hash
    }

    h := sha256.New()

    if node.Left != nil {
        leftHash := mt.computeHash(node.Left)
        h.Write(leftHash[:])
    }

    if node.Right != nil {
        rightHash := mt.computeHash(node.Right)
        h.Write(rightHash[:])
    }

    copy(node.Hash[:], h.Sum(nil))
    return node.Hash
}
```

## Difference Detection

### Algorithm

1. Compare root hashes
2. If equal, trees are identical
3. If different, recursively compare children
4. Record differing leaf buckets

```go
// pkg/antientropy/merkle.go:277-334
func (mt *MerkleTree) Difference(other *MerkleTree) []DifferenceRange {
    if mt.root.Hash.Equal(other.root.Hash) {
        return nil // Trees are identical
    }

    var diffs []DifferenceRange
    mt.findDifferences(mt.root, other.root, &diffs)
    return diffs
}

func (mt *MerkleTree) findDifferences(local, remote *MerkleNode, diffs *[]DifferenceRange) {
    if local.Hash.Equal(remote.Hash) {
        return // Subtrees are identical
    }

    if local.IsLeaf {
        *diffs = append(*diffs, DifferenceRange{
            BucketStart: local.Index,
            BucketEnd:   local.Index,
            LocalHash:   local.Hash,
            RemoteHash:  remote.Hash,
        })
        return
    }

    // Recurse into children
    if local.Left != nil && remote.Left != nil {
        mt.findDifferences(local.Left, remote.Left, diffs)
    }
    if local.Right != nil && remote.Right != nil {
        mt.findDifferences(local.Right, remote.Right, diffs)
    }
}
```

### Difference Range

```go
// pkg/antientropy/merkle.go:297-303
type DifferenceRange struct {
    BucketStart int
    BucketEnd   int
    LocalHash   Hash
    RemoteHash  Hash
}
```

## Anti-Entropy Coordinator

### Structure

```go
// pkg/antientropy/merkle.go:444-450
type AntiEntropy struct {
    localTree  *MerkleTree
    dataSource DataSource
    syncFunc   SyncFunc
    mu         sync.RWMutex
}

type DataSource interface {
    GetAllEntries() []KeyValue
    GetEntriesInBucket(bucket int, buckets int) []KeyValue
}

type SyncFunc func(nodeID string, bucket int, entries []KeyValue) error
```

### Synchronization

```go
// pkg/antientropy/merkle.go:571-590
func (ae *AntiEntropy) Sync(nodeID string, remoteTree *MerkleTree) error {
    diffs := ae.Compare(remoteTree)
    if len(diffs) == 0 {
        return nil
    }

    for _, diff := range diffs {
        entries := ae.dataSource.GetEntriesInBucket(diff.BucketStart, ae.localTree.buckets)
        if err := ae.syncFunc(nodeID, diff.BucketStart, entries); err != nil {
            return err
        }
    }

    return nil
}
```

### Incremental Updates

```go
// pkg/antientropy/merkle.go:609-641
func (ae *AntiEntropy) UpdateKey(kv KeyValue) {
    ae.mu.Lock()
    defer ae.mu.Unlock()

    bucket := ae.localTree.getBucket(kv.Key)

    // Get existing entries in bucket
    existingEntries := ae.dataSource.GetEntriesInBucket(bucket, ae.localTree.buckets)

    // Merge with new entry
    entryMap := make(map[string]KeyValue)
    for _, e := range existingEntries {
        entryMap[string(e.Key)] = e
    }
    entryMap[string(kv.Key)] = kv

    // Rebuild bucket
    merged := make([]KeyValue, 0, len(entryMap))
    for _, e := range entryMap {
        merged = append(merged, e)
    }

    ae.localTree.updateLeaf(bucket, merged)
    ae.localTree.rebuildHashes()
}
```

## Streaming for Large Datasets

```go
// pkg/antientropy/merkle.go:461-470
type StreamingDataSource interface {
    DataSource
    StreamAllEntries(callback func(KeyValue) error) error
    StreamEntriesInBucket(bucket int, buckets int, callback func(KeyValue) error) error
}

// pkg/antientropy/merkle.go:509-561
func (ae *AntiEntropy) rebuildStreaming(source StreamingDataSource) error {
    bucketEntries := make(map[int][]KeyValue)
    batchSize := 10000

    err := source.StreamAllEntries(func(kv KeyValue) error {
        bucket := ae.localTree.getBucket(kv.Key)
        bucketEntries[bucket] = append(bucketEntries[bucket], kv)

        if len(bucketEntries) >= batchSize {
            // Process batch
            for b, kvs := range bucketEntries {
                ae.localTree.updateLeaf(b, kvs)
            }
            bucketEntries = make(map[int][]KeyValue)
        }
        return nil
    })

    // Process remaining
    for b, kvs := range bucketEntries {
        ae.localTree.updateLeaf(b, kvs)
    }

    ae.localTree.rebuildHashes()
    return err
}
```

## Serialization

```go
// pkg/antientropy/merkle.go:369-401
func (mt *MerkleTree) Serialize() []byte {
    // Format: bucket_count(4) | leaf_hashes (32 * buckets)
    data := make([]byte, 4+len(mt.leaves)*32)
    binary.BigEndian.PutUint32(data[0:4], uint32(len(mt.leaves)))

    for i, leaf := range mt.leaves {
        copy(data[4+i*32:], leaf.Hash[:])
    }

    return data
}

func Deserialize(data []byte) (*MerkleTree, error) {
    buckets := int(binary.BigEndian.Uint32(data[0:4]))
    mt := NewMerkleTree(MerkleTreeConfig{Buckets: buckets})

    for i := 0; i < buckets && 4+i*32+32 <= len(data); i++ {
        copy(mt.leaves[i].Hash[:], data[4+i*32:4+i*32+32])
    }

    mt.rebuildHashes()
    return mt, nil
}
```

## Performance Characteristics

### Time Complexity

| Operation | Complexity | Description |
|-----------|------------|-------------|
| Build tree | O(n) | Process n entries |
| Compare roots | O(1) | Single hash comparison |
| Find differences | O(log b) | b = differing buckets |
| Update single key | O(k + log L) | k = bucket size, L = levels |

### Space Complexity

| Buckets | Levels | Memory |
|---------|--------|--------|
| 256 | 8 | ~16 KB |
| 1024 | 10 | ~64 KB |
| 4096 | 12 | ~256 KB |

### Bucket Tuning

More buckets = finer granularity but more overhead:

| Buckets | Granularity | Sync Unit Size (1M keys) |
|---------|-------------|--------------------------|
| 256 | ~3900 keys/bucket | ~3900 keys |
| 1024 | ~1000 keys/bucket | ~1000 keys |
| 4096 | ~250 keys/bucket | ~250 keys |

## Rate Limiting

Anti-entropy is rate-limited to prevent overloading:

```go
// From pkg/ratelimit/ratelimit.go
type AntiEntropyRateLimiterConfig struct {
    BucketsPerSecond:   10,              // Max buckets/sec
    EntriesPerSecond:   1000,            // Max entries/sec
    BytesPerSecond:     5 * 1024 * 1024, // 5 MB/sec
    MaxConcurrentSyncs: 2,               // Max parallel syncs
}
```

## Usage in kvstore

```go
// In cluster/node.go
func (n *Node) startAntiEntropy() {
    ae := antientropy.NewAntiEntropy(
        antientropy.MerkleTreeConfig{Buckets: 1024},
        n.engine, // DataSource
        func(nodeID string, bucket int, entries []KeyValue) error {
            return n.syncBucket(nodeID, bucket, entries)
        },
    )

    go func() {
        ticker := time.NewTicker(n.config.AntiEntropyInterval)
        for range ticker.C {
            for _, peer := range n.gossip.GetAliveMembers() {
                remoteTree := n.fetchMerkleTree(peer.ID)
                ae.Sync(peer.ID, remoteTree)
            }
        }
    }()
}
```

## Related Documentation

- [Quorum Replication](quorum-replication.md) - Read repair as alternative
- [Hinted Handoff](hinted-handoff.md) - Short-term failure recovery
- [Rate Limiting](rate-limiting.md) - Anti-entropy throttling

## References

- Merkle, "A Digital Signature Based on a Conventional Encryption Function", CRYPTO 1987
- DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007
- Cassandra Anti-Entropy: https://cassandra.apache.org/doc/latest/operating/repair.html
