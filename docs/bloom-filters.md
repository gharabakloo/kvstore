# Bloom Filters

This document describes the Bloom filter implementation used to reduce disk reads in the kvstore storage engine.

## Overview

A Bloom filter is a space-efficient probabilistic data structure that tests whether an element is a member of a set. It can have false positives (says "maybe present" when absent) but never false negatives (if it says "definitely not present", it's correct).

**Location:** `pkg/storage/bloomfilter.go`

## Use Case in kvstore

Bloom filters are used in SSTables to quickly determine if a key might exist:

```
Read path without Bloom filter:
  Get(key) → Check all SSTables → Read blocks → Key not found

Read path with Bloom filter:
  Get(key) → Check Bloom filter → "Definitely not here" → Skip SSTable
                               → "Maybe here" → Read blocks
```

**Result**: Eliminates most disk reads for non-existent keys.

## How It Works

### Concept

1. Initialize a bit array of size m
2. Use k independent hash functions
3. To add an element: Set bits at h1(x), h2(x), ..., hk(x)
4. To query: Check if all those bits are set

```
Add "apple":
  h1("apple") → bit 3   [0,0,0,1,0,0,0,0,0,0]
  h2("apple") → bit 7   [0,0,0,1,0,0,0,1,0,0]
  h3("apple") → bit 5   [0,0,0,1,0,1,0,1,0,0]

Query "apple": bits 3,5,7 all set → "Maybe present" ✓
Query "banana": bit 2 not set → "Definitely not present" ✓
```

## Implementation

### Structure

```go
// pkg/storage/bloomfilter.go:14-20
type BloomFilter struct {
    mu      sync.RWMutex
    bits    []uint64     // Bit array stored as uint64 chunks
    size    uint64       // Total number of bits
    k       uint64       // Number of hash functions
    count   uint64       // Number of items added
}
```

### Optimal Sizing

```go
// pkg/storage/bloomfilter.go:23-51
func NewBloomFilter(expectedItems uint64, fpRate float64) *BloomFilter {
    if expectedItems == 0 {
        expectedItems = 1000
    }
    if fpRate <= 0 || fpRate >= 1 {
        fpRate = 0.01
    }

    // Optimal size: m = -n*ln(p) / (ln(2)^2)
    m := uint64(math.Ceil(-float64(expectedItems) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))

    // Round up to multiple of 64
    m = ((m + 63) / 64) * 64

    // Optimal hash functions: k = (m/n) * ln(2)
    k := uint64(math.Ceil(float64(m) / float64(expectedItems) * math.Ln2))
    if k < 1 {
        k = 1
    }
    if k > 30 {
        k = 30
    }

    return &BloomFilter{
        bits: make([]uint64, m/64),
        size: m,
        k:    k,
    }
}
```

### Hash Function

Uses FNV-128 with double hashing technique:

```go
// pkg/storage/bloomfilter.go:99-110
func (bf *BloomFilter) hash(key []byte) (uint64, uint64) {
    h := fnv.New128()
    h.Write(key)
    sum := h.Sum(nil)
    h1 := binary.BigEndian.Uint64(sum[:8])
    h2 := binary.BigEndian.Uint64(sum[8:])
    if h2 == 0 {
        h2 = 1
    }
    return h1, h2
}
```

**Double Hashing**: Generate k hash values using: `hash_i(x) = h1(x) + i * h2(x)`

### Adding Elements

```go
// pkg/storage/bloomfilter.go:53-81
func (bf *BloomFilter) Add(key []byte) {
    bf.mu.Lock()
    defer bf.mu.Unlock()

    h1, h2 := bf.hash(key)

    // Check if likely already present
    isNew := false
    for i := uint64(0); i < bf.k; i++ {
        pos := (h1 + i*h2) % bf.size
        if bf.bits[pos/64]&(1<<(pos%64)) == 0 {
            isNew = true
            break
        }
    }

    // Set bits
    for i := uint64(0); i < bf.k; i++ {
        pos := (h1 + i*h2) % bf.size
        bf.bits[pos/64] |= 1 << (pos % 64)
    }

    // Only count if key appears new
    if isNew {
        bf.count++
    }
}
```

### Querying

```go
// pkg/storage/bloomfilter.go:83-97
func (bf *BloomFilter) Contains(key []byte) bool {
    bf.mu.RLock()
    defer bf.mu.RUnlock()

    h1, h2 := bf.hash(key)
    for i := uint64(0); i < bf.k; i++ {
        pos := (h1 + i*h2) % bf.size
        if bf.bits[pos/64]&(1<<(pos%64)) == 0 {
            return false // Definitely not present
        }
    }
    return true // Maybe present
}
```

## False Positive Rate

### Formula

The probability of a false positive is approximately:

```
p ≈ (1 - e^(-kn/m))^k

Where:
  k = number of hash functions
  n = number of elements
  m = number of bits
```

### Estimated Rate

```go
// pkg/storage/bloomfilter.go:112-119
func (bf *BloomFilter) EstimatedFPRate() float64 {
    bf.mu.RLock()
    defer bf.mu.RUnlock()

    // (1 - e^(-kn/m))^k
    return math.Pow(1-math.Exp(-float64(bf.k)*float64(bf.count)/float64(bf.size)), float64(bf.k))
}
```

### Sizing Guide

| Items | FP Rate | Bits | Bits/Item | Hash Functions |
|-------|---------|------|-----------|----------------|
| 1,000 | 1% | 9,586 | ~10 | 7 |
| 10,000 | 1% | 95,851 | ~10 | 7 |
| 100,000 | 1% | 958,506 | ~10 | 7 |
| 1,000,000 | 1% | 9,585,059 | ~10 | 7 |
| 1,000 | 0.1% | 14,378 | ~14 | 10 |
| 1,000 | 0.01% | 19,171 | ~19 | 13 |

## Serialization

```go
// pkg/storage/bloomfilter.go:133-148
func (bf *BloomFilter) Serialize() []byte {
    bf.mu.RLock()
    defer bf.mu.RUnlock()

    // Format: size(8) + k(8) + count(8) + bits
    buf := make([]byte, 24+len(bf.bits)*8)
    binary.BigEndian.PutUint64(buf[0:8], bf.size)
    binary.BigEndian.PutUint64(buf[8:16], bf.k)
    binary.BigEndian.PutUint64(buf[16:24], bf.count)

    for i, v := range bf.bits {
        binary.BigEndian.PutUint64(buf[24+i*8:], v)
    }
    return buf
}

// pkg/storage/bloomfilter.go:150-176
func DeserializeBloomFilter(data []byte) (*BloomFilter, error) {
    if len(data) < 24 {
        return nil, errors.New("invalid bloom filter data")
    }

    size := binary.BigEndian.Uint64(data[0:8])
    k := binary.BigEndian.Uint64(data[8:16])
    count := binary.BigEndian.Uint64(data[16:24])

    bits := make([]uint64, size/64)
    for i := range bits {
        bits[i] = binary.BigEndian.Uint64(data[24+i*8:])
    }

    return &BloomFilter{
        bits:  bits,
        size:  size,
        k:     k,
        count: count,
    }, nil
}
```

## Operations

### Reset

```go
// pkg/storage/bloomfilter.go:178-187
func (bf *BloomFilter) Reset() {
    bf.mu.Lock()
    defer bf.mu.Unlock()

    for i := range bf.bits {
        bf.bits[i] = 0
    }
    bf.count = 0
}
```

### Merge (Union)

```go
// pkg/storage/bloomfilter.go:189-206
func (bf *BloomFilter) Merge(other *BloomFilter) error {
    bf.mu.Lock()
    defer bf.mu.Unlock()

    if bf.size != other.size || bf.k != other.k {
        return errors.New("bloom filters have different parameters")
    }

    other.mu.RLock()
    defer other.mu.RUnlock()

    for i := range bf.bits {
        bf.bits[i] |= other.bits[i]
    }
    bf.count += other.count // Approximate
    return nil
}
```

## Statistics

```go
// pkg/storage/bloomfilter.go:208-233
type BloomFilterStats struct {
    Size          uint64
    HashFunctions uint64
    ItemCount     uint64
    FillRatio     float64
    EstimatedFP   float64
}

func (bf *BloomFilter) Stats() BloomFilterStats {
    bf.mu.RLock()
    defer bf.mu.RUnlock()

    setBits := uint64(0)
    for _, v := range bf.bits {
        setBits += uint64(popCount(v))
    }

    return BloomFilterStats{
        Size:          bf.size,
        HashFunctions: bf.k,
        ItemCount:     bf.count,
        FillRatio:     float64(setBits) / float64(bf.size),
        EstimatedFP:   math.Pow(1-math.Exp(-float64(bf.k)*float64(bf.count)/float64(bf.size)), float64(bf.k)),
    }
}
```

## Usage in SSTable

### Building

```go
// In sstable.go SSTable creation
func (w *SSTableWriter) writeEntries(entries []*Entry) {
    bf := NewBloomFilter(uint64(len(entries)), 0.01) // 1% FP rate

    for _, entry := range entries {
        bf.Add(entry.Key)
        w.writeEntry(entry)
    }

    // Store bloom filter in SSTable footer
    w.bloomFilter = bf.Serialize()
}
```

### Querying

```go
// In sstable.go SSTable lookup
func (r *SSTableReader) Get(key []byte) (*Entry, error) {
    // Check bloom filter first
    if r.bloomFilter != nil && !r.bloomFilter.Contains(key) {
        return nil, ErrKeyNotFound // Definitely not here
    }

    // Bloom filter says "maybe" - do actual lookup
    return r.searchBlocks(key)
}
```

## Configuration

From `config/config.go`:

```go
BloomFilterFPRate: 0.01,  // 1% false positive rate
```

Profiles:
- **Balanced**: 1% FP rate (~10 bits/key)
- **High-Throughput**: 5% FP rate (~7 bits/key)
- **Strong-Consistency**: 0.1% FP rate (~14 bits/key)

## Performance Impact

### Memory

| Keys per SSTable | FP Rate | Memory |
|------------------|---------|--------|
| 10,000 | 1% | ~12 KB |
| 100,000 | 1% | ~120 KB |
| 1,000,000 | 1% | ~1.2 MB |

### Read Performance

Without Bloom filter (checking 10 SSTables):
- 10 block reads for missing key = 10-50ms

With Bloom filter:
- 10 filter checks (~10µs) + 0 block reads = ~10µs
- 99% of missing keys eliminated immediately

## Related Documentation

- [LSM-Tree Storage](lsm-tree-storage.md) - Overall storage architecture
- [Compaction Strategies](compaction-strategies.md) - When filters are rebuilt

## References

- Bloom, "Space/Time Trade-offs in Hash Coding with Allowable Errors", 1970
- Kirsch & Mitzenmacher, "Less Hashing, Same Performance: Building a Better Bloom Filter", 2006
- LevelDB Bloom Filter: https://github.com/google/leveldb/blob/main/util/bloom.cc
