// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sync"
)

// BloomFilter is a probabilistic data structure for membership testing.
type BloomFilter struct {
	mu      sync.RWMutex
	bits    []uint64     // Bit array stored as uint64 chunks
	size    uint64       // Total number of bits
	k       uint64       // Number of hash functions
	count   uint64       // Number of items added
}

// NewBloomFilter creates a bloom filter optimized for n items with fp false positive rate.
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
	
	// Optimal number of hash functions: k = (m/n) * ln(2)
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

// Add adds a key to the bloom filter.
// Only increments count for likely-new keys (avoids counting duplicates).
func (bf *BloomFilter) Add(key []byte) {
	bf.mu.Lock()
	defer bf.mu.Unlock()

	h1, h2 := bf.hash(key)

	// Check if key is likely already present (all bits set)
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

// Contains checks if a key might be in the set.
// Returns true if possibly in set, false if definitely not.
func (bf *BloomFilter) Contains(key []byte) bool {
	bf.mu.RLock()
	defer bf.mu.RUnlock()

	h1, h2 := bf.hash(key)
	for i := uint64(0); i < bf.k; i++ {
		pos := (h1 + i*h2) % bf.size
		if bf.bits[pos/64]&(1<<(pos%64)) == 0 {
			return false
		}
	}
	return true
}

// hash computes two hash values for double hashing.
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

// EstimatedFPRate returns the estimated false positive rate.
func (bf *BloomFilter) EstimatedFPRate() float64 {
	bf.mu.RLock()
	defer bf.mu.RUnlock()
	
	// (1 - e^(-kn/m))^k
	return math.Pow(1-math.Exp(-float64(bf.k)*float64(bf.count)/float64(bf.size)), float64(bf.k))
}

// Count returns the number of items added.
func (bf *BloomFilter) Count() uint64 {
	bf.mu.RLock()
	defer bf.mu.RUnlock()
	return bf.count
}

// Size returns the size in bits.
func (bf *BloomFilter) Size() uint64 {
	return bf.size
}

// Serialize serializes the bloom filter to bytes.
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

// DeserializeBloomFilter deserializes a bloom filter from bytes.
func DeserializeBloomFilter(data []byte) (*BloomFilter, error) {
	if len(data) < 24 {
		return nil, errors.New("invalid bloom filter data")
	}

	size := binary.BigEndian.Uint64(data[0:8])
	k := binary.BigEndian.Uint64(data[8:16])
	count := binary.BigEndian.Uint64(data[16:24])

	expectedLen := 24 + int(size/64)*8
	if len(data) != expectedLen {
		return nil, fmt.Errorf("bloom filter data length mismatch: got %d, expected %d", len(data), expectedLen)
	}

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

// Reset clears the bloom filter.
func (bf *BloomFilter) Reset() {
	bf.mu.Lock()
	defer bf.mu.Unlock()
	
	for i := range bf.bits {
		bf.bits[i] = 0
	}
	bf.count = 0
}

// Merge merges another bloom filter into this one (union).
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

// Stats returns statistics about the bloom filter.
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

// popCount counts the number of set bits in a uint64.
func popCount(x uint64) int {
	count := 0
	for x != 0 {
		count++
		x &= x - 1
	}
	return count
}
