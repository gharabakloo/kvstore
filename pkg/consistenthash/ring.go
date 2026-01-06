// Package consistenthash implements consistent hashing with virtual nodes.
package consistenthash

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"sync"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// debug enables invariant checking. Set via DEBUG_RING env var.
var debug = os.Getenv("DEBUG_RING") == "1"

// HashFunc is a function that computes a hash for a given key.
type HashFunc func(data []byte) uint64

// DefaultHash uses SHA256 and takes the first 8 bytes as uint64.
func DefaultHash(data []byte) uint64 {
	h := sha256.Sum256(data)
	return binary.BigEndian.Uint64(h[:8])
}

// Node represents a physical node in the cluster.
type Node struct {
	ID      string            `json:"id"`
	Address string            `json:"address"`
	DC      string            `json:"datacenter,omitempty"` // Data center for rack-aware placement
	Rack    string            `json:"rack,omitempty"`
	Weight  int               `json:"weight"` // For heterogeneous hardware
	Tags    map[string]string `json:"tags,omitempty"`
}

// VirtualNode represents a virtual node on the hash ring.
type VirtualNode struct {
	Hash     uint64
	PhysNode *Node
	Index    int // Virtual node index for this physical node
}

// Ring implements consistent hashing with virtual nodes.
// Thread-Safety: All public methods are thread-safe using RWMutex.
// - Writes (AddNode, RemoveNode) acquire write lock
// - Reads (GetNode, GetNodes, etc.) acquire read lock
// - Multiple concurrent reads are allowed
// - Writes block all operations
type Ring struct {
	mu           sync.RWMutex
	hashFunc     HashFunc
	virtualNodes int                 // Number of virtual nodes per physical node
	nodes        map[string]*Node    // Physical nodes by ID
	ring         []VirtualNode       // Sorted virtual nodes
	nodeRing     map[string][]uint64 // Hash positions per node

	// Invariants (protected by mu):
	// 1. len(ring) == sum(len(nodeRing[id]) for all ids)
	// 2. ring is always sorted by Hash
	// 3. All VirtualNode.PhysNode pointers are valid (in nodes map)
	// 4. nodeRing keys == nodes keys
}

// NewRing creates a new consistent hash ring.
func NewRing(virtualNodes int, hashFunc HashFunc) *Ring {
	if hashFunc == nil {
		hashFunc = DefaultHash
	}
	if virtualNodes < 1 {
		virtualNodes = 150
	}
	return &Ring{
		hashFunc:     hashFunc,
		virtualNodes: virtualNodes,
		nodes:        make(map[string]*Node),
		ring:         make([]VirtualNode, 0),
		nodeRing:     make(map[string][]uint64),
	}
}

// AddNode adds a physical node to the ring with virtual nodes.
// Thread-safe: Acquires write lock. Blocks all other operations.
// Idempotent: Adding same node ID twice is a no-op.
func (r *Ring) AddNode(node *Node) {
	if node == nil {
		log.Warn("[CONSISTENTHASH] Attempted to add nil node to ring")
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[node.ID]; exists {
		return // Node already exists
	}

	weight := node.Weight
	if weight < 1 {
		weight = 1
	}
	numVirtual := r.virtualNodes * weight

	r.nodes[node.ID] = node
	r.nodeRing[node.ID] = make([]uint64, 0, numVirtual)

	for i := 0; i < numVirtual; i++ {
		key := fmt.Sprintf("%s#%d", node.ID, i)
		hash := r.hashFunc([]byte(key))
		vn := VirtualNode{
			Hash:     hash,
			PhysNode: node,
			Index:    i,
		}
		r.ring = append(r.ring, vn)
		r.nodeRing[node.ID] = append(r.nodeRing[node.ID], hash)
	}

	// Keep ring sorted by hash
	sort.Slice(r.ring, func(i, j int) bool {
		return r.ring[i].Hash < r.ring[j].Hash
	})

	// Verify invariants in debug mode
	if debug {
		r.checkInvariants()
	}
}

// RemoveNode removes a physical node and all its virtual nodes from the ring.
// Thread-safe: Acquires write lock. Blocks all other operations.
// Idempotent: Removing non-existent node is a no-op.
func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[nodeID]; !exists {
		return
	}

	// Remove virtual nodes belonging to this physical node
	newRing := make([]VirtualNode, 0, len(r.ring)-r.virtualNodes)
	for _, vn := range r.ring {
		if vn.PhysNode.ID != nodeID {
			newRing = append(newRing, vn)
		}
	}
	r.ring = newRing

	delete(r.nodes, nodeID)
	delete(r.nodeRing, nodeID)

	// Verify invariants in debug mode
	if debug {
		r.checkInvariants()
	}
}

// GetNode returns the primary node responsible for the given key.
// Thread-safe: Acquires read lock. Multiple concurrent reads allowed.
// Returns nil if ring is empty.
func (r *Ring) GetNode(key string) *Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return nil
	}

	hash := r.hashFunc([]byte(key))
	idx := r.search(hash)
	return r.ring[idx].PhysNode
}

// GetNodes returns N unique physical nodes responsible for replicating the key.
// It walks clockwise on the ring to find N distinct physical nodes.
// Thread-safe: Acquires read lock. Multiple concurrent reads allowed.
// Returns fewer than N nodes if ring has fewer physical nodes.
func (r *Ring) GetNodes(key string, n int) []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return nil
	}

	numNodes := len(r.nodes)
	if n > numNodes {
		n = numNodes
	}

	hash := r.hashFunc([]byte(key))
	idx := r.search(hash)

	result := make([]*Node, 0, n)
	seen := make(map[string]bool)

	for i := 0; i < len(r.ring) && len(result) < n; i++ {
		vn := r.ring[(idx+i)%len(r.ring)]
		if !seen[vn.PhysNode.ID] {
			seen[vn.PhysNode.ID] = true
			result = append(result, vn.PhysNode)
		}
	}

	return result
}

// GetNodesExcluding returns N nodes excluding specified node IDs (for sloppy quorum).
func (r *Ring) GetNodesExcluding(key string, n int, exclude map[string]bool) []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return nil
	}

	hash := r.hashFunc([]byte(key))
	idx := r.search(hash)

	result := make([]*Node, 0, n)
	seen := make(map[string]bool)

	for i := 0; i < len(r.ring) && len(result) < n; i++ {
		vn := r.ring[(idx+i)%len(r.ring)]
		nodeID := vn.PhysNode.ID
		if !seen[nodeID] && !exclude[nodeID] {
			seen[nodeID] = true
			result = append(result, vn.PhysNode)
		}
	}

	return result
}

// GetPreferenceList returns the full preference list for a key.
// This includes primary replicas and potential hint destinations.
func (r *Ring) GetPreferenceList(key string, n int) PreferenceList {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.ring) == 0 {
		return PreferenceList{}
	}

	hash := r.hashFunc([]byte(key))
	idx := r.search(hash)

	primary := make([]*Node, 0, n)
	secondary := make([]*Node, 0)
	seen := make(map[string]bool)

	for i := 0; i < len(r.ring); i++ {
		vn := r.ring[(idx+i)%len(r.ring)]
		if seen[vn.PhysNode.ID] {
			continue
		}
		seen[vn.PhysNode.ID] = true

		if len(primary) < n {
			primary = append(primary, vn.PhysNode)
		} else {
			secondary = append(secondary, vn.PhysNode)
		}
	}

	return PreferenceList{
		Key:       key,
		Hash:      hash,
		Primary:   primary,
		Secondary: secondary,
	}
}

// PreferenceList contains primary and secondary nodes for a key.
type PreferenceList struct {
	Key       string
	Hash      uint64
	Primary   []*Node // Primary replica nodes
	Secondary []*Node // Backup nodes for sloppy quorum
}

// search finds the first virtual node with hash >= target.
func (r *Ring) search(hash uint64) int {
	idx := sort.Search(len(r.ring), func(i int) bool {
		return r.ring[i].Hash >= hash
	})
	if idx >= len(r.ring) {
		idx = 0 // Wrap around
	}
	return idx
}

// GetAllNodes returns all physical nodes in the ring.
func (r *Ring) GetAllNodes() []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]*Node, 0, len(r.nodes))
	for _, node := range r.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// GetNode returns a specific node by ID.
func (r *Ring) GetNodeByID(id string) *Node {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.nodes[id]
}

// Size returns the number of physical nodes.
func (r *Ring) Size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// VirtualNodeCount returns total virtual nodes on the ring.
func (r *Ring) VirtualNodeCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.ring)
}

// GetKeyRange returns the key range a node is responsible for.
func (r *Ring) GetKeyRange(nodeID string) []KeyRange {
	r.mu.RLock()
	defer r.mu.RUnlock()

	hashes, ok := r.nodeRing[nodeID]
	if !ok {
		return nil
	}

	ranges := make([]KeyRange, 0, len(hashes))
	for _, hash := range hashes {
		// Find predecessor
		idx := sort.Search(len(r.ring), func(i int) bool {
			return r.ring[i].Hash >= hash
		})
		predIdx := (idx - 1 + len(r.ring)) % len(r.ring)

		ranges = append(ranges, KeyRange{
			Start: r.ring[predIdx].Hash + 1,
			End:   hash,
		})
	}

	return ranges
}

// KeyRange represents a range of hash values.
type KeyRange struct {
	Start uint64
	End   uint64
}

// Contains checks if a hash falls within this range.
func (kr KeyRange) Contains(hash uint64) bool {
	if kr.Start <= kr.End {
		return hash >= kr.Start && hash <= kr.End
	}
	// Wrap-around case
	return hash >= kr.Start || hash <= kr.End
}

// Stats returns statistics about the ring distribution.
func (r *Ring) Stats() RingStats {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stats := RingStats{
		PhysicalNodes:      len(r.nodes),
		VirtualNodes:       len(r.ring),
		VirtualPerPhysical: r.virtualNodes,
		Distribution:       make(map[string]float64),
	}

	if len(r.ring) == 0 {
		return stats
	}

	// Calculate distribution
	totalRange := uint64(1<<64 - 1)
	nodeRanges := make(map[string]uint64)

	for i := range r.ring {
		vn := r.ring[i]
		prevIdx := (i - 1 + len(r.ring)) % len(r.ring)
		prev := r.ring[prevIdx]

		var rangeSize uint64
		if vn.Hash >= prev.Hash {
			rangeSize = vn.Hash - prev.Hash
		} else {
			rangeSize = (totalRange - prev.Hash) + vn.Hash
		}
		nodeRanges[vn.PhysNode.ID] += rangeSize
	}

	for nodeID, rangeSum := range nodeRanges {
		stats.Distribution[nodeID] = float64(rangeSum) / float64(totalRange) * 100
	}

	return stats
}

// checkInvariants verifies ring invariants. Must be called with mu held.
// This is expensive and should only be used in testing/debug mode.
func (r *Ring) checkInvariants() {
	// Invariant 1: Virtual node count matches
	expectedVirtual := 0
	for _, hashes := range r.nodeRing {
		expectedVirtual += len(hashes)
	}
	if len(r.ring) != expectedVirtual {
		panic(fmt.Sprintf("Invariant violation: ring has %d virtual nodes but expected %d",
			len(r.ring), expectedVirtual))
	}

	// Invariant 2: Ring is sorted
	for i := 1; i < len(r.ring); i++ {
		if r.ring[i].Hash < r.ring[i-1].Hash {
			panic(fmt.Sprintf("Invariant violation: ring not sorted at index %d", i))
		}
	}

	// Invariant 3: All VirtualNode.PhysNode pointers are valid
	for i, vn := range r.ring {
		if vn.PhysNode == nil {
			panic(fmt.Sprintf("Invariant violation: nil PhysNode at ring index %d", i))
		}
		if _, ok := r.nodes[vn.PhysNode.ID]; !ok {
			panic(fmt.Sprintf("Invariant violation: virtual node points to non-existent physical node %s",
				vn.PhysNode.ID))
		}
	}

	// Invariant 4: nodeRing keys match nodes keys
	for id := range r.nodes {
		if _, ok := r.nodeRing[id]; !ok {
			panic(fmt.Sprintf("Invariant violation: node %s exists but has no nodeRing entry", id))
		}
	}
	for id := range r.nodeRing {
		if _, ok := r.nodes[id]; !ok {
			panic(fmt.Sprintf("Invariant violation: nodeRing has entry for non-existent node %s", id))
		}
	}
}

// RingStats holds statistics about the hash ring.
type RingStats struct {
	PhysicalNodes      int
	VirtualNodes       int
	VirtualPerPhysical int
	Distribution       map[string]float64 // Percentage of ring owned by each node
}
