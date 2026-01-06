// Package antientropy implements anti-entropy using Merkle trees for replica synchronization.
package antientropy

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// Hash represents a SHA256 hash.
type Hash [32]byte

// String returns the hex representation.
func (h Hash) String() string {
	return hex.EncodeToString(h[:])
}

// IsZero returns true if hash is all zeros.
func (h Hash) IsZero() bool {
	for _, b := range h {
		if b != 0 {
			return false
		}
	}
	return true
}

// Equal compares two hashes.
func (h Hash) Equal(other Hash) bool {
	return bytes.Equal(h[:], other[:])
}

// MerkleNode represents a node in the Merkle tree.
type MerkleNode struct {
	Hash     Hash        `json:"hash"`
	Level    int         `json:"level"`
	Index    int         `json:"index"`
	StartKey []byte      `json:"start_key,omitempty"`
	EndKey   []byte      `json:"end_key,omitempty"`
	Left     *MerkleNode `json:"-"`
	Right    *MerkleNode `json:"-"`
	IsLeaf   bool        `json:"is_leaf"`
	KeyCount int         `json:"key_count,omitempty"`
}

// MerkleTree is a hash tree for efficient data synchronization.
type MerkleTree struct {
	root          *MerkleNode
	leaves        []*MerkleNode
	buckets       int
	keyRangeStart []byte
	keyRangeEnd   []byte
	mu            sync.RWMutex
}

// MerkleTreeConfig holds Merkle tree configuration.
type MerkleTreeConfig struct {
	// Buckets is the number of leaf buckets (should be power of 2).
	// More buckets = finer granularity for detecting differences.
	Buckets int

	// KeyRangeStart is the inclusive start of the key range to track.
	// If nil, starts from the beginning of the keyspace.
	// For wrap-around ranges (e.g., consistent hashing), set KeyRangeEnd < KeyRangeStart.
	KeyRangeStart []byte

	// KeyRangeEnd is the exclusive end of the key range to track.
	// If nil, extends to the end of the keyspace.
	// For wrap-around ranges (e.g., consistent hashing), set KeyRangeEnd < KeyRangeStart.
	KeyRangeEnd []byte
}

// DefaultMerkleTreeConfig returns default configuration.
func DefaultMerkleTreeConfig() MerkleTreeConfig {
	return MerkleTreeConfig{
		Buckets:       1024,
		KeyRangeStart: nil,
		KeyRangeEnd:   nil,
	}
}

// NewMerkleTree creates a new Merkle tree.
func NewMerkleTree(cfg MerkleTreeConfig) *MerkleTree {
	// Ensure buckets is power of 2
	buckets := cfg.Buckets
	if buckets <= 0 {
		buckets = 1024
	}
	buckets = nextPowerOf2(buckets)

	mt := &MerkleTree{
		buckets:       buckets,
		keyRangeStart: cfg.KeyRangeStart,
		keyRangeEnd:   cfg.KeyRangeEnd,
		leaves:        make([]*MerkleNode, buckets),
	}

	// Initialize leaf nodes
	for i := 0; i < buckets; i++ {
		mt.leaves[i] = &MerkleNode{
			Level:  0,
			Index:  i,
			IsLeaf: true,
		}
	}

	// Build tree structure
	mt.buildTree()

	return mt
}

// nextPowerOf2 returns the next power of 2 >= n.
func nextPowerOf2(n int) int {
	if n <= 1 {
		return 1
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	return n + 1
}

// buildTree builds the tree structure from leaves.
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

// Update updates the tree with key-value pairs.
func (mt *MerkleTree) Update(entries []KeyValue) {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	// Group entries by bucket
	bucketEntries := make(map[int][]KeyValue)
	for _, kv := range entries {
		bucket := mt.getBucket(kv.Key)
		bucketEntries[bucket] = append(bucketEntries[bucket], kv)
	}

	// Update leaf hashes
	for bucket, kvs := range bucketEntries {
		mt.updateLeaf(bucket, kvs)
	}

	// Rebuild internal hashes
	mt.rebuildHashes()
}

// KeyValue represents a key-value pair for hashing.
type KeyValue struct {
	Key       []byte
	Value     []byte
	Timestamp int64
}

// getBucket returns the bucket index for a key.
func (mt *MerkleTree) getBucket(key []byte) int {
	h := sha256.Sum256(key)
	// Use first 4 bytes as bucket selector
	bucket := int(binary.BigEndian.Uint32(h[:4])) % mt.buckets
	return bucket
}

// updateLeaf updates a leaf node's hash.
func (mt *MerkleTree) updateLeaf(bucket int, entries []KeyValue) {
	if bucket < 0 || bucket >= len(mt.leaves) {
		return
	}

	leaf := mt.leaves[bucket]

	// Sort entries by key for deterministic hashing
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

	if len(entries) > 0 {
		leaf.StartKey = entries[0].Key
		leaf.EndKey = entries[len(entries)-1].Key
	}
}

// rebuildHashes rebuilds all internal node hashes.
func (mt *MerkleTree) rebuildHashes() {
	if mt.root == nil {
		return
	}
	mt.computeHash(mt.root)
}

// computeHash recursively computes node hashes.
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

// RootHash returns the root hash.
func (mt *MerkleTree) RootHash() Hash {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	if mt.root == nil {
		return Hash{}
	}
	return mt.root.Hash
}

// Difference finds differing ranges between two Merkle trees.
func (mt *MerkleTree) Difference(other *MerkleTree) []DifferenceRange {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	if mt.root == nil || other == nil || other.root == nil {
		return nil
	}

	// If roots match, trees are identical
	if mt.root.Hash.Equal(other.root.Hash) {
		return nil
	}

	var diffs []DifferenceRange
	mt.findDifferences(mt.root, other.root, &diffs)

	return diffs
}

// DifferenceRange represents a range of keys that differs.
type DifferenceRange struct {
	BucketStart int
	BucketEnd   int
	LocalHash   Hash
	RemoteHash  Hash
}

// findDifferences recursively finds differing subtrees.
func (mt *MerkleTree) findDifferences(local, remote *MerkleNode, diffs *[]DifferenceRange) {
	if local == nil || remote == nil {
		return
	}

	// If hashes match, subtrees are identical
	if local.Hash.Equal(remote.Hash) {
		return
	}

	// If this is a leaf, record the difference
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

// GetLeafHash returns the hash of a specific leaf bucket.
func (mt *MerkleTree) GetLeafHash(bucket int) Hash {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	if bucket < 0 || bucket >= len(mt.leaves) {
		return Hash{}
	}
	return mt.leaves[bucket].Hash
}

// GetLevel returns all nodes at a specific level.
func (mt *MerkleTree) GetLevel(level int) []*MerkleNode {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	var nodes []*MerkleNode
	mt.collectLevel(mt.root, level, &nodes)
	return nodes
}

func (mt *MerkleTree) collectLevel(node *MerkleNode, targetLevel int, nodes *[]*MerkleNode) {
	if node == nil {
		return
	}
	if node.Level == targetLevel {
		*nodes = append(*nodes, node)
		return
	}
	mt.collectLevel(node.Left, targetLevel, nodes)
	mt.collectLevel(node.Right, targetLevel, nodes)
}

// Serialize serializes the tree to bytes.
func (mt *MerkleTree) Serialize() []byte {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	// Serialize leaf hashes
	data := make([]byte, 4+len(mt.leaves)*32)
	binary.BigEndian.PutUint32(data[0:4], uint32(len(mt.leaves)))

	for i, leaf := range mt.leaves {
		copy(data[4+i*32:], leaf.Hash[:])
	}

	return data
}

// Deserialize deserializes a tree from bytes.
func Deserialize(data []byte) (*MerkleTree, error) {
	if len(data) < 4 {
		return nil, nil
	}

	buckets := int(binary.BigEndian.Uint32(data[0:4]))

	mt := NewMerkleTree(MerkleTreeConfig{Buckets: buckets})

	for i := 0; i < buckets && 4+i*32+32 <= len(data); i++ {
		copy(mt.leaves[i].Hash[:], data[4+i*32:4+i*32+32])
	}

	mt.rebuildHashes()
	return mt, nil
}

// Stats returns tree statistics.
type MerkleTreeStats struct {
	Buckets        int
	Levels         int
	TotalNodes     int
	NonEmptyLeaves int
	RootHash       string
}

func (mt *MerkleTree) Stats() MerkleTreeStats {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	nonEmpty := 0
	for _, leaf := range mt.leaves {
		if !leaf.Hash.IsZero() {
			nonEmpty++
		}
	}

	levels := 0
	if mt.root != nil {
		levels = mt.root.Level + 1
	}

	return MerkleTreeStats{
		Buckets:        mt.buckets,
		Levels:         levels,
		TotalNodes:     mt.countNodes(mt.root),
		NonEmptyLeaves: nonEmpty,
		RootHash:       mt.root.Hash.String(),
	}
}

func (mt *MerkleTree) countNodes(node *MerkleNode) int {
	if node == nil {
		return 0
	}
	return 1 + mt.countNodes(node.Left) + mt.countNodes(node.Right)
}

// AntiEntropy coordinates replica synchronization.
type AntiEntropy struct {
	localTree  *MerkleTree
	dataSource DataSource
	syncFunc   SyncFunc
	mu         sync.RWMutex
}

// DataSource provides data for building Merkle trees.
type DataSource interface {
	// GetAllEntries returns all keys with their hashes.
	// DEPRECATED: Use StreamAllEntries for large datasets.
	GetAllEntries() []KeyValue
	// GetEntriesInBucket returns entries in a specific bucket
	GetEntriesInBucket(bucket int, buckets int) []KeyValue
}

// StreamingDataSource extends DataSource with streaming capabilities.
// Implementations should use this for large datasets to avoid memory issues.
type StreamingDataSource interface {
	DataSource
	// StreamAllEntries calls the callback for each entry.
	// Returns error if iteration fails or callback returns error.
	StreamAllEntries(callback func(KeyValue) error) error
	// StreamEntriesInBucket calls the callback for entries in a specific bucket.
	StreamEntriesInBucket(bucket int, buckets int, callback func(KeyValue) error) error
}

// SyncFunc is called to sync specific key ranges with a remote node.
type SyncFunc func(nodeID string, bucket int, entries []KeyValue) error

// NewAntiEntropy creates a new anti-entropy coordinator.
func NewAntiEntropy(cfg MerkleTreeConfig, source DataSource, syncFunc SyncFunc) *AntiEntropy {
	ae := &AntiEntropy{
		localTree:  NewMerkleTree(cfg),
		dataSource: source,
		syncFunc:   syncFunc,
	}

	// Build initial tree (log error but continue - tree can be rebuilt later)
	if err := ae.Rebuild(); err != nil {
		log.Warn("[ANTIENTROPY] Initial tree build failed (will retry): %v", err)
	}

	return ae
}

// Rebuild rebuilds the local Merkle tree from the data source.
// For large datasets, use RebuildStreaming() instead.
// Returns an error if streaming rebuild fails (non-streaming always succeeds).
func (ae *AntiEntropy) Rebuild() error {
	ae.mu.Lock()
	defer ae.mu.Unlock()

	// Try streaming rebuild if data source supports it
	if streamingSource, ok := ae.dataSource.(StreamingDataSource); ok {
		return ae.rebuildStreaming(streamingSource)
	}

	// Fallback to loading all entries into memory
	entries := ae.dataSource.GetAllEntries()
	ae.localTree.Update(entries)
	return nil
}

// rebuildStreaming rebuilds the tree using streaming to minimize memory usage.
func (ae *AntiEntropy) rebuildStreaming(source StreamingDataSource) error {
	// Group entries by bucket as we stream through them
	bucketEntries := make(map[int][]KeyValue)
	batchSize := 10000 // Process entries in memory-bounded batches

	// Clear existing leaf hashes
	for _, leaf := range ae.localTree.leaves {
		leaf.Hash = Hash{}
		leaf.KeyCount = 0
		leaf.StartKey = nil
		leaf.EndKey = nil
	}

	processBatch := func() {
		if len(bucketEntries) == 0 {
			return
		}
		// Update leaves for accumulated entries
		for bucket, kvs := range bucketEntries {
			ae.localTree.updateLeaf(bucket, kvs)
		}
		// Clear the map for next batch
		bucketEntries = make(map[int][]KeyValue)
	}

	count := 0
	err := source.StreamAllEntries(func(kv KeyValue) error {
		bucket := ae.localTree.getBucket(kv.Key)
		bucketEntries[bucket] = append(bucketEntries[bucket], kv)
		count++

		// Process batch when we have enough entries
		if count >= batchSize {
			processBatch()
			count = 0
		}
		return nil
	})

	if err != nil {
		// Log error and return it so caller knows rebuild may be incomplete
		log.Error("[ANTIENTROPY] Streaming rebuild failed: %v", err)
		return fmt.Errorf("streaming rebuild failed: %w", err)
	}

	// Process remaining entries
	processBatch()

	// Rebuild internal hashes
	ae.localTree.rebuildHashes()
	return nil
}

// Compare compares local tree with a remote tree and returns differences.
func (ae *AntiEntropy) Compare(remoteTree *MerkleTree) []DifferenceRange {
	ae.mu.RLock()
	defer ae.mu.RUnlock()

	return ae.localTree.Difference(remoteTree)
}

// Sync synchronizes with a remote node.
func (ae *AntiEntropy) Sync(nodeID string, remoteTree *MerkleTree) error {
	diffs := ae.Compare(remoteTree)
	if len(diffs) == 0 {
		return nil
	}

	ae.mu.RLock()
	buckets := ae.localTree.buckets
	ae.mu.RUnlock()

	for _, diff := range diffs {
		entries := ae.dataSource.GetEntriesInBucket(diff.BucketStart, buckets)
		if err := ae.syncFunc(nodeID, diff.BucketStart, entries); err != nil {
			return err
		}
	}

	return nil
}

// LocalTree returns the local Merkle tree.
func (ae *AntiEntropy) LocalTree() *MerkleTree {
	ae.mu.RLock()
	defer ae.mu.RUnlock()
	return ae.localTree
}

// RootHash returns the local tree's root hash.
func (ae *AntiEntropy) RootHash() Hash {
	ae.mu.RLock()
	defer ae.mu.RUnlock()
	return ae.localTree.RootHash()
}

// UpdateKey updates a single key in the tree.
// This performs an incremental update by fetching all existing entries
// in the affected bucket and recomputing the hash.
func (ae *AntiEntropy) UpdateKey(kv KeyValue) {
	ae.mu.Lock()
	defer ae.mu.Unlock()

	ae.updateKeyIncremental(kv)
}

// UpdateKeys updates multiple keys in the tree.
// This performs incremental updates by fetching existing entries
// for each affected bucket and recomputing their hashes.
func (ae *AntiEntropy) UpdateKeys(kvs []KeyValue) {
	ae.mu.Lock()
	defer ae.mu.Unlock()

	if len(kvs) == 0 {
		return
	}

	// Group keys by bucket to minimize data source calls
	bucketKeys := make(map[int][]KeyValue)
	for _, kv := range kvs {
		bucket := ae.localTree.getBucket(kv.Key)
		bucketKeys[bucket] = append(bucketKeys[bucket], kv)
	}

	// Update each affected bucket
	for bucket, newKeys := range bucketKeys {
		ae.updateBucketIncremental(bucket, newKeys)
	}

	// Rebuild internal node hashes
	ae.localTree.rebuildHashes()
}

// updateKeyIncremental updates a single key incrementally.
func (ae *AntiEntropy) updateKeyIncremental(kv KeyValue) {
	bucket := ae.localTree.getBucket(kv.Key)
	ae.updateBucketIncremental(bucket, []KeyValue{kv})
	ae.localTree.rebuildHashes()
}

// updateBucketIncremental updates a bucket by merging new keys with existing entries.
func (ae *AntiEntropy) updateBucketIncremental(bucket int, newKeys []KeyValue) {
	// Get all existing entries in this bucket from the data source
	existingEntries := ae.dataSource.GetEntriesInBucket(bucket, ae.localTree.buckets)

	// Build a map for efficient merging (key -> entry)
	entryMap := make(map[string]KeyValue, len(existingEntries)+len(newKeys))
	for _, e := range existingEntries {
		entryMap[string(e.Key)] = e
	}

	// Merge new keys: update existing or add new
	for _, kv := range newKeys {
		keyStr := string(kv.Key)
		if existing, exists := entryMap[keyStr]; exists {
			// Only update if new entry is newer (higher timestamp)
			if kv.Timestamp >= existing.Timestamp {
				entryMap[keyStr] = kv
			}
		} else {
			// Add new entry
			entryMap[keyStr] = kv
		}
	}

	// Convert map back to slice
	mergedEntries := make([]KeyValue, 0, len(entryMap))
	for _, e := range entryMap {
		// Skip tombstones (deleted keys) - they shouldn't contribute to hash
		// But we keep them if they have value (tombstone marker in value)
		mergedEntries = append(mergedEntries, e)
	}

	// Update the leaf with all entries in this bucket
	ae.localTree.updateLeaf(bucket, mergedEntries)
}

// DeleteKey removes a key from the tree.
// This is done by fetching all entries in the bucket, removing the key,
// and recomputing the hash.
func (ae *AntiEntropy) DeleteKey(key []byte) {
	ae.mu.Lock()
	defer ae.mu.Unlock()

	bucket := ae.localTree.getBucket(key)

	// Get all existing entries in this bucket
	existingEntries := ae.dataSource.GetEntriesInBucket(bucket, ae.localTree.buckets)

	// Filter out the deleted key
	filteredEntries := make([]KeyValue, 0, len(existingEntries))
	for _, e := range existingEntries {
		if !bytes.Equal(e.Key, key) {
			filteredEntries = append(filteredEntries, e)
		}
	}

	// Update the leaf
	ae.localTree.updateLeaf(bucket, filteredEntries)
	ae.localTree.rebuildHashes()
}
