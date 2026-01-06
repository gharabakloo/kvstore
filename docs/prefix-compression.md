# Prefix Compression

This document describes the prefix compression technique used in SSTable data blocks to reduce storage size.

## Overview

Prefix compression (also called front compression or incremental encoding) exploits the fact that consecutive keys in sorted order often share common prefixes. Instead of storing full keys, we store the shared prefix length and only the differing suffix.

**Location:** `pkg/storage/prefix_compression.go`

## How It Works

### Without Compression

```
Key 1: "user:alice:profile"     → 18 bytes
Key 2: "user:alice:settings"    → 19 bytes
Key 3: "user:bob:profile"       → 16 bytes
Key 4: "user:bob:settings"      → 17 bytes
                          Total: 70 bytes
```

### With Prefix Compression

```
Key 1: shared=0,  suffix="user:alice:profile"    → 18 bytes
Key 2: shared=11, suffix="settings"              → 8 bytes  (saves 11)
Key 3: shared=5,  suffix="bob:profile"           → 11 bytes (saves 5)
Key 4: shared=9,  suffix="settings"              → 8 bytes  (saves 9)
                                           Total: 45 bytes (36% reduction)
```

## Implementation

### Constants

```go
// pkg/storage/prefix_compression.go:12-15
const (
    RestartInterval = 16    // Full key every 16 entries
    MaxSharedBytes  = 1024  // Maximum shared prefix length
)
```

### Block Builder

```go
// pkg/storage/prefix_compression.go:17-28
type PrefixBlockBuilder struct {
    buffer     bytes.Buffer
    restarts   []uint32      // Offsets of restart points
    counter    int           // Entries since last restart
    lastKey    []byte        // Last key for prefix calculation
    entryCount int
    finished   bool
    varintBuf  [binary.MaxVarintLen64]byte
}
```

### Adding Entries

```go
// pkg/storage/prefix_compression.go:39-82
func (bb *PrefixBlockBuilder) Add(entry *Entry) int {
    if bb.finished {
        return 0
    }

    key := entry.Key
    var shared int

    if bb.counter < RestartInterval && len(bb.lastKey) > 0 {
        // Calculate shared prefix with last key
        shared = bb.sharedPrefix(bb.lastKey, key)
        if shared > MaxSharedBytes {
            shared = MaxSharedBytes
        }
    } else {
        // Restart point: store full key
        if bb.counter >= RestartInterval {
            bb.restarts = append(bb.restarts, uint32(bb.buffer.Len()))
            bb.counter = 0
        }
        shared = 0
    }

    nonShared := len(key) - shared

    // Encode value with metadata
    valueData := bb.encodeValue(entry)

    // Write: shared_len | non_shared_len | value_len | key_delta | value
    bb.writeVarint(uint64(shared))
    bb.writeVarint(uint64(nonShared))
    bb.writeVarint(uint64(len(valueData)))
    bb.buffer.Write(key[shared:]) // Only non-shared portion
    bb.buffer.Write(valueData)

    bb.lastKey = append(bb.lastKey[:0], key...)
    bb.counter++
    bb.entryCount++

    return bb.buffer.Len() - startLen
}
```

### Shared Prefix Calculation

```go
// pkg/storage/prefix_compression.go:118-129
func (bb *PrefixBlockBuilder) sharedPrefix(a, b []byte) int {
    n := len(a)
    if len(b) < n {
        n = len(b)
    }
    for i := 0; i < n; i++ {
        if a[i] != b[i] {
            return i
        }
    }
    return n
}
```

### Block Format

```
┌─────────────────────────────────────────────────────────────────┐
│                         Entry Region                             │
├─────────────────────────────────────────────────────────────────┤
│  Entry 0 (restart point - full key):                            │
│  ┌─────────┬──────────┬───────────┬──────────┬─────────────────┐│
│  │shared=0 │non_shared│ value_len │ full key │ value + meta    ││
│  │(varint) │(varint)  │ (varint)  │          │                 ││
│  └─────────┴──────────┴───────────┴──────────┴─────────────────┘│
│                                                                  │
│  Entry 1 (compressed):                                          │
│  ┌─────────┬──────────┬───────────┬────────────┬───────────────┐│
│  │shared=N │non_shared│ value_len │ key suffix │ value + meta  ││
│  │(varint) │(varint)  │ (varint)  │            │               ││
│  └─────────┴──────────┴───────────┴────────────┴───────────────┘│
│                                                                  │
│  ... entries 2-15 (compressed) ...                              │
│                                                                  │
│  Entry 16 (restart point - full key):                           │
│  ...                                                             │
├─────────────────────────────────────────────────────────────────┤
│                       Restart Array                              │
│  ┌────────────┬────────────┬────────────┬───────────────────────┤
│  │ restart[0] │ restart[1] │    ...     │ num_restarts (4 bytes)│
│  │ (4 bytes)  │ (4 bytes)  │            │                       │
│  └────────────┴────────────┴────────────┴───────────────────────┘
└─────────────────────────────────────────────────────────────────┘
```

### Finishing the Block

```go
// pkg/storage/prefix_compression.go:158-179
func (bb *PrefixBlockBuilder) Finish() []byte {
    if bb.finished {
        return bb.buffer.Bytes()
    }
    bb.finished = true

    // Append restart points
    for _, restart := range bb.restarts {
        buf := make([]byte, 4)
        binary.LittleEndian.PutUint32(buf, restart)
        bb.buffer.Write(buf)
    }

    // Append number of restarts
    buf := make([]byte, 4)
    binary.LittleEndian.PutUint32(buf, uint32(len(bb.restarts)))
    bb.buffer.Write(buf)

    return bb.buffer.Bytes()
}
```

## Block Reader

### Structure

```go
// pkg/storage/prefix_compression.go:203-208
type PrefixBlockReader struct {
    data     []byte
    restarts []uint32
    dataEnd  int      // End of data region
}
```

### Initialization

```go
// pkg/storage/prefix_compression.go:210-237
func NewPrefixBlockReader(data []byte) (*PrefixBlockReader, error) {
    if len(data) < 4 {
        return nil, errors.New("block too small")
    }

    // Read number of restarts from end
    numRestarts := binary.LittleEndian.Uint32(data[len(data)-4:])

    // Calculate restarts array location
    restartsStart := len(data) - 4 - int(numRestarts)*4

    // Read restart points
    restarts := make([]uint32, numRestarts)
    for i := uint32(0); i < numRestarts; i++ {
        offset := restartsStart + int(i)*4
        restarts[i] = binary.LittleEndian.Uint32(data[offset:])
    }

    return &PrefixBlockReader{
        data:     data,
        restarts: restarts,
        dataEnd:  restartsStart,
    }, nil
}
```

### Key Lookup

```go
// pkg/storage/prefix_compression.go:240-252
func (br *PrefixBlockReader) Get(key []byte) (*Entry, error) {
    // Binary search on restart points
    restartIdx := br.searchRestarts(key)

    var startOffset int
    if restartIdx > 0 {
        startOffset = int(br.restarts[restartIdx-1])
    }

    // Linear scan from restart point
    return br.scanFromOffset(startOffset, key)
}
```

### Binary Search on Restarts

```go
// pkg/storage/prefix_compression.go:255-277
func (br *PrefixBlockReader) searchRestarts(key []byte) int {
    left, right := 0, len(br.restarts)

    for left < right {
        mid := (left + right) / 2

        // Decode key at restart point (shared=0, so full key)
        restartKey, _, err := br.decodeKeyAt(int(br.restarts[mid]))
        if err != nil {
            right = mid
            continue
        }

        cmp := bytes.Compare(restartKey, key)
        if cmp < 0 {
            left = mid + 1
        } else {
            right = mid
        }
    }

    return left
}
```

### Scanning from Restart Point

```go
// pkg/storage/prefix_compression.go:319-382
func (br *PrefixBlockReader) scanFromOffset(startOffset int, searchKey []byte) (*Entry, error) {
    pos := startOffset
    var currentKey []byte

    for pos < br.dataEnd {
        shared, n := binary.Uvarint(br.data[pos:])
        pos += n

        nonShared, n := binary.Uvarint(br.data[pos:])
        pos += n

        valueLen, n := binary.Uvarint(br.data[pos:])
        pos += n

        // Reconstruct key
        keyDelta := br.data[pos : pos+int(nonShared)]
        pos += int(nonShared)

        if shared == 0 {
            currentKey = make([]byte, nonShared)
            copy(currentKey, keyDelta)
        } else {
            newKey := make([]byte, int(shared)+int(nonShared))
            copy(newKey, currentKey[:shared])
            copy(newKey[shared:], keyDelta)
            currentKey = newKey
        }

        // Compare
        cmp := bytes.Compare(currentKey, searchKey)
        if cmp == 0 {
            valueData := br.data[pos : pos+int(valueLen)]
            return br.decodeValueData(currentKey, valueData)
        }
        if cmp > 0 {
            return nil, nil // Passed the key
        }

        pos += int(valueLen)
    }

    return nil, nil
}
```

## Iterator

```go
// pkg/storage/prefix_compression.go:439-511
type PrefixBlockIterator struct {
    reader  *PrefixBlockReader
    pos     int
    lastKey []byte
    current *Entry
    err     error
}

func (it *PrefixBlockIterator) Next() bool {
    if it.pos >= it.reader.dataEnd {
        return false
    }

    // Decode entry...
    // Reconstruct key from shared + delta...
    // Decode value...

    it.current = entry
    return true
}
```

## Value Encoding

```go
// pkg/storage/prefix_compression.go:86-115
func (bb *PrefixBlockBuilder) encodeValue(entry *Entry) []byte {
    flags := byte(0)
    if entry.Tombstone {
        flags |= 0x01
    }
    if entry.TTL > 0 {
        flags |= 0x02
    }

    // Format: value + timestamp(8) + [ttl(8)] + flags(1)
    size := len(entry.Value) + 9
    if entry.TTL > 0 {
        size += 8
    }

    buf := make([]byte, size)
    offset := copy(buf, entry.Value)
    binary.BigEndian.PutUint64(buf[offset:], uint64(entry.Timestamp))
    offset += 8

    if entry.TTL > 0 {
        binary.BigEndian.PutUint64(buf[offset:], uint64(entry.TTL))
        offset += 8
    }

    buf[offset] = flags
    return buf
}
```

## CRC Protection

```go
// pkg/storage/prefix_compression.go:543-570
func EncodeBlockWithTrailer(data []byte, compressionType byte) []byte {
    crc := crc32.ChecksumIEEE(data)

    result := make([]byte, len(data)+5)
    copy(result, data)
    result[len(data)] = compressionType
    binary.LittleEndian.PutUint32(result[len(data)+1:], crc)

    return result
}

func DecodeBlockWithTrailer(data []byte) ([]byte, byte, error) {
    blockData := data[:len(data)-5]
    compressionType := data[len(data)-5]
    expectedCRC := binary.LittleEndian.Uint32(data[len(data)-4:])

    actualCRC := crc32.ChecksumIEEE(blockData)
    if actualCRC != expectedCRC {
        return nil, 0, errors.New("block CRC mismatch")
    }

    return blockData, compressionType, nil
}
```

## Performance

### Compression Ratio

Typical compression ratios:

| Key Pattern | Compression |
|-------------|-------------|
| Random keys | 5-10% |
| Sequential IDs | 40-60% |
| Hierarchical paths | 50-70% |
| Timestamps | 60-80% |

### Lookup Cost

Binary search on restart points: O(log(n/RestartInterval))
Linear scan within restart interval: O(RestartInterval)
Total: O(log(n/16) + 16) ≈ O(log n)

### Trade-offs

| RestartInterval | Compression | Lookup Speed |
|-----------------|-------------|--------------|
| 4 | Lower | Faster |
| 16 (default) | Medium | Medium |
| 64 | Higher | Slower |

## Configuration

```go
// Default: restart every 16 keys
RestartInterval = 16

// Maximum shared prefix to avoid pathological cases
MaxSharedBytes = 1024
```

## Related Documentation

- [LSM-Tree Storage](lsm-tree-storage.md) - SSTable structure
- [Bloom Filters](bloom-filters.md) - Combined with prefix compression

## References

- LevelDB Block Format: https://github.com/google/leveldb/blob/main/doc/table_format.md
- RocksDB Block-based Table: https://github.com/facebook/rocksdb/wiki/Rocksdb-BlockBasedTable-Format
