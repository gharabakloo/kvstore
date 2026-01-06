// Package replication implements quorum-based replication for distributed operations.
package replication

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

var (
	ErrQuorumNotMet     = errors.New("quorum not met")
	ErrNoAvailableNodes = errors.New("no available nodes")
	ErrTimeout          = errors.New("operation timed out")
	ErrConflict         = errors.New("version conflict detected")
)

// Default timeout values
const (
	DefaultWriteTimeout     = 5 * time.Second  // Default timeout for write operations
	DefaultReadTimeout      = 3 * time.Second  // Default timeout for read operations
	DefaultQuickReadTimeout = 2 * time.Second  // Timeout for quick read operations (e.g., before delete)
	DefaultDrainTimeout     = 10 * time.Second // Timeout for draining response channels
)

// drainResponses drains remaining responses from a channel to prevent goroutine leaks.
// Should be called in a goroutine when returning early after quorum is met.
func drainResponses(ch <-chan ReplicaResponse, remaining int) {
	for i := 0; i < remaining; i++ {
		select {
		case <-ch:
			// Discard response
		case <-time.After(DefaultDrainTimeout):
			// Timeout waiting for remaining responses - goroutines may have failed
			return
		}
	}
}

// ConsistencyLevel defines the consistency requirements for operations.
type ConsistencyLevel int

const (
	LevelOne    ConsistencyLevel = iota // Only one replica must respond
	LevelQuorum                         // Majority must respond
	LevelAll                            // All replicas must respond
)

// ReplicationConfig holds replication configuration.
type ReplicationConfig struct {
	ReplicationFactor int // N - number of replicas
	WriteQuorum       int // W - writes needed for success
	ReadQuorum        int // R - reads needed for success
	WriteTimeout      time.Duration
	ReadTimeout       time.Duration
	SloppyQuorum      bool    // Allow sloppy quorum
	ReadRepair        bool    // Enable read repair
	ReadRepairChance  float64 // Probability of triggering read repair (0.0-1.0)
}

// DefaultReplicationConfig returns default configuration.
func DefaultReplicationConfig() ReplicationConfig {
	return ReplicationConfig{
		ReplicationFactor: 3,
		WriteQuorum:       2,
		ReadQuorum:        2,
		WriteTimeout:      DefaultWriteTimeout,
		ReadTimeout:       DefaultReadTimeout,
		SloppyQuorum:      true,
		ReadRepair:        true, // Enable by default
		ReadRepairChance:  1.0,  // Always repair (100%)
	}
}

// VectorClock tracks causality for conflict detection.
type VectorClock struct {
	Entries map[string]uint64 `json:"entries"`
	mu      sync.RWMutex
}

// NewVectorClock creates a new vector clock.
func NewVectorClock() *VectorClock {
	return &VectorClock{
		Entries: make(map[string]uint64),
	}
}

// Increment increments the counter for a node.
func (vc *VectorClock) Increment(nodeID string) {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	vc.Entries[nodeID]++
}

// Get gets the counter for a node.
func (vc *VectorClock) Get(nodeID string) uint64 {
	vc.mu.RLock()
	defer vc.mu.RUnlock()
	return vc.Entries[nodeID]
}

// Merge merges another vector clock into this one.
// Automatically prunes if the result exceeds MaxVectorClockSize.
func (vc *VectorClock) Merge(other *VectorClock) {
	vc.mu.Lock()
	other.mu.RLock()

	for node, count := range other.Entries {
		if count > vc.Entries[node] {
			vc.Entries[node] = count
		}
	}

	other.mu.RUnlock()
	needsPrune := len(vc.Entries) > MaxVectorClockSize
	vc.mu.Unlock()

	// Prune outside the lock to avoid deadlock
	if needsPrune {
		vc.Prune()
	}
}

// VectorClockComparison represents the result of comparing two vector clocks.
type VectorClockComparison int

const (
	VCBefore     VectorClockComparison = -1 // vc happened before other
	VCEqual      VectorClockComparison = 0  // vc and other are equal
	VCAfter      VectorClockComparison = 1  // vc happened after other
	VCConcurrent VectorClockComparison = 2  // vc and other are concurrent (conflict)
)

// Compare compares two vector clocks.
// Returns: VCBefore (-1) if vc < other, VCEqual (0) if equal,
// VCAfter (1) if vc > other, VCConcurrent (2) if concurrent (conflict)
func (vc *VectorClock) Compare(other *VectorClock) VectorClockComparison {
	vc.mu.RLock()
	defer vc.mu.RUnlock()
	other.mu.RLock()
	defer other.mu.RUnlock()

	less := false
	greater := false

	// Check all keys in this clock
	for node, count := range vc.Entries {
		otherCount := other.Entries[node]
		if count < otherCount {
			less = true
		} else if count > otherCount {
			greater = true
		}
	}

	// Check keys only in other clock
	for node, count := range other.Entries {
		if _, ok := vc.Entries[node]; !ok && count > 0 {
			less = true
		}
	}

	if less && greater {
		return VCConcurrent // Concurrent - conflict
	} else if less {
		return VCBefore
	} else if greater {
		return VCAfter
	}
	return VCEqual // Truly equal
}

// Equal returns true if both vector clocks are equal.
func (vc *VectorClock) Equal(other *VectorClock) bool {
	return vc.Compare(other) == VCEqual
}

// IsConcurrent returns true if the clocks are concurrent (conflict).
func (vc *VectorClock) IsConcurrent(other *VectorClock) bool {
	return vc.Compare(other) == VCConcurrent
}

// Clone creates a copy of the vector clock.
func (vc *VectorClock) Clone() *VectorClock {
	vc.mu.RLock()
	defer vc.mu.RUnlock()

	clone := NewVectorClock()
	for k, v := range vc.Entries {
		clone.Entries[k] = v
	}
	return clone
}

// MaxVectorClockSize is the maximum number of entries in a vector clock.
// Prevents unbounded growth as nodes join and leave the cluster.
const MaxVectorClockSize = 100

// Prune removes the oldest/smallest entries if the clock exceeds MaxVectorClockSize.
// Keeps entries with the highest counters as they represent the most recent activity.
func (vc *VectorClock) Prune() {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	if len(vc.Entries) <= MaxVectorClockSize {
		return
	}

	// Find minimum count to remove entries with lowest activity
	toRemove := len(vc.Entries) - MaxVectorClockSize

	// Create slice of entries sorted by count (ascending)
	type entry struct {
		nodeID string
		count  uint64
	}
	entries := make([]entry, 0, len(vc.Entries))
	for nodeID, count := range vc.Entries {
		entries = append(entries, entry{nodeID, count})
	}

	// Simple selection: remove entries with lowest counts
	for i := 0; i < toRemove; i++ {
		minIdx := 0
		for j := 1; j < len(entries); j++ {
			if entries[j].count < entries[minIdx].count {
				minIdx = j
			}
		}
		delete(vc.Entries, entries[minIdx].nodeID)
		// Remove from slice by swapping with last
		entries[minIdx] = entries[len(entries)-1]
		entries = entries[:len(entries)-1]
	}
}

// Size returns the number of entries in the vector clock.
func (vc *VectorClock) Size() int {
	vc.mu.RLock()
	defer vc.mu.RUnlock()
	return len(vc.Entries)
}

// VersionedValue represents a value with version information.
type VersionedValue struct {
	Value     []byte       `json:"value"`
	Clock     *VectorClock `json:"clock"`
	Timestamp int64        `json:"timestamp"`
	Tombstone bool         `json:"tombstone,omitempty"`
}

// ReplicaResponse represents a response from a replica.
type ReplicaResponse struct {
	NodeID  string
	Value   *VersionedValue
	Success bool
	Error   error
	Latency time.Duration
}

// ReplicaClient interface for communicating with replicas.
type ReplicaClient interface {
	// Get retrieves a value from a replica
	Get(ctx context.Context, nodeID string, key []byte) (*VersionedValue, error)
	// Put stores a value on a replica
	Put(ctx context.Context, nodeID string, key []byte, value *VersionedValue) error
	// Delete deletes a value on a replica
	Delete(ctx context.Context, nodeID string, key []byte, clock *VectorClock) error
	// IsAvailable checks if a node is available
	IsAvailable(nodeID string) bool
}

// Coordinator coordinates distributed operations.
type Coordinator struct {
	config       ReplicationConfig
	client       ReplicaClient
	nodeSelector NodeSelector
	localNodeID  string

	// Metrics
	readOps             atomic.Int64
	writeOps            atomic.Int64
	readLatency         atomic.Int64
	writeLatency        atomic.Int64
	readRepairs         atomic.Int64 // Number of read repair operations
	repairedNodes       atomic.Int64 // Total nodes repaired
	repairFailures      atomic.Int64 // Failed repair attempts
	sloppyWrites        atomic.Int64 // Successful sloppy quorum writes
	sloppyWriteFailures atomic.Int64 // Failed sloppy quorum writes
}

// NodeSelector selects replica nodes for a key.
type NodeSelector interface {
	// SelectNodes returns N nodes responsible for a key
	SelectNodes(key []byte, n int) []string
	// SelectNodesExcluding returns nodes excluding specified IDs
	SelectNodesExcluding(key []byte, n int, exclude map[string]bool) []string
}

// NewCoordinator creates a new replication coordinator.
func NewCoordinator(config ReplicationConfig, client ReplicaClient, selector NodeSelector, localNodeID string) *Coordinator {
	return &Coordinator{
		config:       config,
		client:       client,
		nodeSelector: selector,
		localNodeID:  localNodeID,
	}
}

// Read performs a quorum read.
func (c *Coordinator) Read(ctx context.Context, key []byte) (*VersionedValue, error) {
	start := time.Now()
	defer func() {
		c.readOps.Add(1)
		c.readLatency.Add(time.Since(start).Microseconds())
	}()

	// Select replica nodes
	nodes := c.nodeSelector.SelectNodes(key, c.config.ReplicationFactor)
	if len(nodes) == 0 {
		return nil, ErrNoAvailableNodes
	}

	log.Debug("[REPLICATION] Reading key=%s from nodes: %v (quorum=%d)", string(key), nodes, c.config.ReadQuorum)

	// Determine effective quorum
	quorum := c.config.ReadQuorum
	if quorum > len(nodes) {
		quorum = len(nodes)
	}

	// Create two contexts:
	// 1. quorumCtx - for the main read operation (cancelled when Read() returns)
	// 2. bgCtx - for background goroutines to complete even after quorum is met
	//    This allows late responses to be collected for read repair
	quorumCtx, quorumCancel := context.WithTimeout(ctx, c.config.ReadTimeout)
	defer quorumCancel()

	// Background context lives longer to allow read repair to collect late responses
	// It has extra time beyond the read timeout for stragglers
	bgTimeout := c.config.ReadTimeout + 500*time.Millisecond
	bgCtx, bgCancel := context.WithTimeout(context.Background(), bgTimeout)

	// Send reads in parallel using background context
	// This ensures requests aren't cancelled when quorum is met
	responseCh := make(chan ReplicaResponse, len(nodes))
	for _, nodeID := range nodes {
		go func(id string) {
			respStart := time.Now()
			value, err := c.client.Get(bgCtx, id, key)
			responseCh <- ReplicaResponse{
				NodeID:  id,
				Value:   value,
				Success: err == nil,
				Error:   err,
				Latency: time.Since(respStart),
			}
		}(nodeID)
	}

	// Collect responses until quorum
	var responses []ReplicaResponse
	successCount := 0
	totalNodes := len(nodes)

	for i := 0; i < totalNodes; i++ {
		select {
		case resp := <-responseCh:
			responses = append(responses, resp)
			if resp.Success {
				log.Debug("[REPLICATION] Read from %s succeeded", resp.NodeID)
				successCount++
			} else {
				log.Debug("[REPLICATION] Read from %s failed: %v", resp.NodeID, resp.Error)
			}
			if successCount >= quorum {
				// Quorum met - resolve value
				latest, err := c.resolveReadConflict(responses)
				if err == nil && latest != nil {
					// Collect remaining responses in background for read repair
					remaining := totalNodes - i - 1
					if remaining > 0 {
						// Pass bgCancel so it can be cancelled after repair completes
						go c.collectRemainingAndRepair(key, latest, responses, responseCh, remaining, bgCancel)
					} else {
						// All responses collected, do repair directly
						bgCancel() // No more background work needed
						go c.detectAndRepairStaleReplicas(key, latest, responses)
					}
				} else {
					bgCancel() // No repair needed, cancel background context
				}
				return latest, err
			}
		case <-quorumCtx.Done():
			bgCancel() // Cancel background operations on timeout
			if successCount > 0 {
				latest, err := c.resolveReadConflict(responses)
				// Still try repair with what we have
				if err == nil && latest != nil {
					go c.detectAndRepairStaleReplicas(key, latest, responses)
				}
				return latest, err
			}
			return nil, ErrTimeout
		}
	}

	// All responses collected but quorum not met during loop
	// (This happens if we had failures)
	bgCancel() // All responses received, cancel background context
	if successCount >= quorum {
		latest, err := c.resolveReadConflict(responses)
		if err == nil && latest != nil {
			go c.detectAndRepairStaleReplicas(key, latest, responses)
		}
		return latest, err
	}

	return nil, fmt.Errorf("%w: got %d, need %d", ErrQuorumNotMet, successCount, quorum)
}

// resolveReadConflict resolves conflicts between replica responses.
func (c *Coordinator) resolveReadConflict(responses []ReplicaResponse) (*VersionedValue, error) {
	var latest *VersionedValue
	var conflicts []*VersionedValue

	for _, resp := range responses {
		if !resp.Success || resp.Value == nil {
			continue
		}

		if latest == nil {
			latest = resp.Value
			continue
		}

		// Handle nil clocks - use timestamp comparison as fallback
		if latest.Clock == nil || resp.Value.Clock == nil {
			// Use timestamp as tiebreaker when clocks are missing
			if resp.Value.Timestamp > latest.Timestamp {
				latest = resp.Value
			}
			continue
		}

		cmp := latest.Clock.Compare(resp.Value.Clock)
		switch cmp {
		case VCBefore: // latest < resp.Value
			latest = resp.Value
		case VCAfter: // latest > resp.Value
			// Keep latest
		case VCConcurrent: // Concurrent - conflict!
			conflicts = append(conflicts, resp.Value)
		case VCEqual: // Equal - keep latest
			// Keep latest
		}
	}

	if len(conflicts) > 0 {
		// For now, use timestamp as tiebreaker (last-write-wins)
		for _, conflict := range conflicts {
			if conflict.Timestamp > latest.Timestamp {
				latest = conflict
			}
		}
		// TODO: Could return all conflicts for client resolution
	}

	return latest, nil
}

// Write performs a quorum write.
func (c *Coordinator) Write(ctx context.Context, key, value []byte) error {
	start := time.Now()
	defer func() {
		c.writeOps.Add(1)
		c.writeLatency.Add(time.Since(start).Microseconds())
	}()

	// First, read to get current version (with a short timeout, failure is OK)
	readCtx, readCancel := context.WithTimeout(context.Background(), DefaultQuickReadTimeout)
	currentValue, _ := c.Read(readCtx, key)
	readCancel()

	// Create new versioned value
	newValue := &VersionedValue{
		Value:     value,
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}

	if currentValue != nil && currentValue.Clock != nil {
		newValue.Clock = currentValue.Clock.Clone()
	}
	newValue.Clock.Increment(c.localNodeID)

	return c.writeToReplicas(ctx, key, newValue)
}

// WriteWithClock performs a write with an existing vector clock.
func (c *Coordinator) WriteWithClock(ctx context.Context, key, value []byte, clock *VectorClock) error {
	newValue := &VersionedValue{
		Value:     value,
		Clock:     clock.Clone(),
		Timestamp: time.Now().UnixNano(),
	}
	newValue.Clock.Increment(c.localNodeID)

	return c.writeToReplicas(ctx, key, newValue)
}

// writeToReplicas writes to replica nodes.
func (c *Coordinator) writeToReplicas(ctx context.Context, key []byte, value *VersionedValue) error {
	// Select replica nodes
	nodes := c.nodeSelector.SelectNodes(key, c.config.ReplicationFactor)
	if len(nodes) == 0 {
		return ErrNoAvailableNodes
	}

	log.Debug("[REPLICATION] Writing key=%s to nodes: %v (quorum=%d)", string(key), nodes, c.config.WriteQuorum)

	// Determine effective quorum
	quorum := c.config.WriteQuorum
	if quorum > len(nodes) {
		quorum = len(nodes)
	}

	// Create context with timeout
	ctx, cancel := context.WithTimeout(ctx, c.config.WriteTimeout)
	defer cancel()

	// Track unavailable nodes for hinted handoff
	unavailable := make(map[string]bool)

	// Send writes in parallel
	responseCh := make(chan ReplicaResponse, len(nodes))
	for _, nodeID := range nodes {
		go func(id string) {
			err := c.client.Put(ctx, id, key, value)
			responseCh <- ReplicaResponse{
				NodeID:  id,
				Success: err == nil,
				Error:   err,
			}
		}(nodeID)
	}

	// Collect responses until quorum
	successCount := 0
	totalNodes := len(nodes)
	for i := 0; i < totalNodes; i++ {
		select {
		case resp := <-responseCh:
			if resp.Success {
				log.Debug("[REPLICATION] Write to %s succeeded", resp.NodeID)
				successCount++
			} else {
				log.Debug("[REPLICATION] Write to %s failed: %v", resp.NodeID, resp.Error)
				unavailable[resp.NodeID] = true
			}
			if successCount >= quorum {
				// Drain remaining responses in background to prevent goroutine leaks
				remaining := totalNodes - i - 1
				if remaining > 0 {
					go drainResponses(responseCh, remaining)
				}
				// Try sloppy quorum for remaining nodes if enabled
				if c.config.SloppyQuorum && len(unavailable) > 0 {
					go c.doSloppyWrite(ctx, key, value, unavailable)
				}
				return nil
			}
		case <-ctx.Done():
			// Drain remaining responses in background
			remaining := totalNodes - i
			if remaining > 0 {
				go drainResponses(responseCh, remaining)
			}
			if successCount >= quorum {
				return nil
			}
			return ErrTimeout
		}
	}

	if successCount >= quorum {
		return nil
	}

	return fmt.Errorf("%w: got %d, need %d", ErrQuorumNotMet, successCount, quorum)
}

// doSloppyWrite writes to alternate nodes for unavailable primaries.
func (c *Coordinator) doSloppyWrite(ctx context.Context, key []byte, value *VersionedValue, unavailable map[string]bool) {
	// Select alternate nodes
	alternates := c.nodeSelector.SelectNodesExcluding(key, len(unavailable), unavailable)

	succeeded := 0
	failed := 0
	for _, nodeID := range alternates {
		// Write as hint (the actual hint storage is handled elsewhere)
		if err := c.client.Put(ctx, nodeID, key, value); err != nil {
			log.Warn("[REPLICATION] Sloppy write to %s failed: %v", nodeID, err)
			c.sloppyWriteFailures.Add(1)
			failed++
		} else {
			log.Debug("[REPLICATION] Sloppy write to %s succeeded", nodeID)
			c.sloppyWrites.Add(1)
			succeeded++
		}
	}

	if failed > 0 {
		log.Warn("[REPLICATION] Sloppy write summary for key=%s: %d succeeded, %d failed",
			string(key), succeeded, failed)
	}
}

// Delete performs a quorum delete.
func (c *Coordinator) Delete(ctx context.Context, key []byte) error {
	// First, read to get current version (with a short timeout, failure is OK)
	readCtx, readCancel := context.WithTimeout(context.Background(), DefaultQuickReadTimeout)
	currentValue, _ := c.Read(readCtx, key)
	readCancel()

	clock := NewVectorClock()
	if currentValue != nil && currentValue.Clock != nil {
		clock = currentValue.Clock.Clone()
	}
	clock.Increment(c.localNodeID)

	// Write tombstone
	tombstone := &VersionedValue{
		Clock:     clock,
		Timestamp: time.Now().UnixNano(),
		Tombstone: true,
	}

	log.Debug("[REPLICATION] Delete key=%s: creating tombstone with ts=%d", string(key), tombstone.Timestamp)

	return c.writeToReplicas(ctx, key, tombstone)
}

// detectAndRepairStaleReplicas identifies stale replicas and repairs them.
func (c *Coordinator) detectAndRepairStaleReplicas(key []byte, latest *VersionedValue, responses []ReplicaResponse) {
	var staleNodes []string

	for _, resp := range responses {
		// Skip failed requests (couldn't communicate with node)
		if !resp.Success {
			continue
		}

		// Check if this replica is stale (includes nil values - missing keys)
		if c.isStale(resp.Value, latest) {
			staleNodes = append(staleNodes, resp.NodeID)
		}
	}

	if len(staleNodes) > 0 {
		// Check if read repair is enabled and should be triggered
		if !c.config.ReadRepair {
			log.Debug("[READ-REPAIR] Skipped (disabled): %d stale replica(s) for key=%s", len(staleNodes), string(key))
			return
		}

		// Apply read repair probability
		if c.config.ReadRepairChance < 1.0 {
			if rand.Float64() > c.config.ReadRepairChance {
				log.Debug("[READ-REPAIR] Skipped (probability): %d stale replica(s) for key=%s", len(staleNodes), string(key))
				return
			}
		}

		log.Debug("[READ-REPAIR] Detected %d stale replica(s) for key=%s: %v", len(staleNodes), string(key), staleNodes)
		c.readRepairs.Add(1)

		// Use background context with timeout for repair
		ctx, cancel := context.WithTimeout(context.Background(), c.config.WriteTimeout)
		defer cancel()
		c.ReadRepair(ctx, key, latest, staleNodes)
	}
}

// collectRemainingAndRepair waits for remaining responses and then performs read repair.
// This is called in a goroutine after quorum is met to collect stragglers.
// bgCancel is called when all background work is complete to clean up the background context.
func (c *Coordinator) collectRemainingAndRepair(
	key []byte,
	latest *VersionedValue,
	existingResponses []ReplicaResponse,
	responseCh <-chan ReplicaResponse,
	remaining int,
	bgCancel context.CancelFunc,
) {
	// Ensure background context is cancelled when we're done
	defer bgCancel()

	// Create a copy of existing responses to avoid race conditions
	allResponses := make([]ReplicaResponse, len(existingResponses), len(existingResponses)+remaining)
	copy(allResponses, existingResponses)

	// Collect remaining responses with a short timeout
	// We don't want to wait forever for slow/dead nodes
	collectTimeout := 500 * time.Millisecond
	if c.config.ReadTimeout > 0 && c.config.ReadTimeout < collectTimeout {
		collectTimeout = c.config.ReadTimeout
	}

	collectCtx, cancel := context.WithTimeout(context.Background(), collectTimeout)
	defer cancel()

	collected := 0
	for collected < remaining {
		select {
		case resp := <-responseCh:
			allResponses = append(allResponses, resp)
			collected++
			if resp.Success {
				log.Debug("[READ-REPAIR] Collected late response from %s", resp.NodeID)
			} else {
				log.Debug("[READ-REPAIR] Late response from %s failed: %v", resp.NodeID, resp.Error)
			}
		case <-collectCtx.Done():
			// Timeout waiting for remaining responses
			log.Debug("[READ-REPAIR] Timeout collecting remaining responses (%d/%d collected)", collected, remaining)
			goto doRepair
		}
	}

	log.Debug("[READ-REPAIR] Collected all %d remaining responses", remaining)

doRepair:
	// Now perform read repair with all collected responses
	c.detectAndRepairStaleReplicas(key, latest, allResponses)
}

// isStale checks if a value is stale compared to the latest version.
func (c *Coordinator) isStale(value, latest *VersionedValue) bool {
	// Handle nil value - missing key is considered stale if latest exists
	if value == nil {
		return latest != nil
	}
	if latest == nil {
		return false
	}

	// Handle nil clocks
	if value.Clock == nil || latest.Clock == nil {
		return value.Timestamp < latest.Timestamp
	}

	cmp := value.Clock.Compare(latest.Clock)
	return cmp == VCBefore // value < latest
}

// ReadRepair performs read repair on stale replicas.
func (c *Coordinator) ReadRepair(ctx context.Context, key []byte, latest *VersionedValue, staleNodes []string) {
	repaired := 0
	failed := 0

	for _, nodeID := range staleNodes {
		err := c.client.Put(ctx, nodeID, key, latest)
		if err != nil {
			log.Warn("[READ-REPAIR] Failed to repair %s: %v", nodeID, err)
			c.repairFailures.Add(1)
			failed++
		} else {
			log.Debug("[READ-REPAIR] Successfully repaired %s", nodeID)
			c.repairedNodes.Add(1)
			repaired++
		}
	}

	log.Debug("[READ-REPAIR] Completed for key=%s: %d repaired, %d failed", string(key), repaired, failed)
}

// Stats returns coordinator statistics.
type CoordinatorStats struct {
	ReadOps           int64
	WriteOps          int64
	AvgReadLatencyUs  float64
	AvgWriteLatencyUs float64
	ReadRepairs       int64   // Number of read repair operations triggered
	RepairedNodes     int64   // Total stale nodes successfully repaired
	RepairFailures    int64   // Failed repair attempts
	RepairSuccessRate float64 // Success rate of repairs (0.0-1.0)
}

func (c *Coordinator) Stats() CoordinatorStats {
	readOps := c.readOps.Load()
	writeOps := c.writeOps.Load()

	avgReadLat := float64(0)
	avgWriteLat := float64(0)

	if readOps > 0 {
		avgReadLat = float64(c.readLatency.Load()) / float64(readOps)
	}
	if writeOps > 0 {
		avgWriteLat = float64(c.writeLatency.Load()) / float64(writeOps)
	}

	readRepairs := c.readRepairs.Load()
	repairedNodes := c.repairedNodes.Load()
	repairFailures := c.repairFailures.Load()

	repairSuccessRate := float64(0)
	totalRepairAttempts := repairedNodes + repairFailures
	if totalRepairAttempts > 0 {
		repairSuccessRate = float64(repairedNodes) / float64(totalRepairAttempts)
	}

	return CoordinatorStats{
		ReadOps:           readOps,
		WriteOps:          writeOps,
		AvgReadLatencyUs:  avgReadLat,
		AvgWriteLatencyUs: avgWriteLat,
		ReadRepairs:       readRepairs,
		RepairedNodes:     repairedNodes,
		RepairFailures:    repairFailures,
		RepairSuccessRate: repairSuccessRate,
	}
}

// QuorumCalculator helps calculate quorum values.
type QuorumCalculator struct {
	N int // Replication factor
}

// NewQuorumCalculator creates a quorum calculator.
func NewQuorumCalculator(n int) *QuorumCalculator {
	return &QuorumCalculator{N: n}
}

// StrongConsistency returns W and R for strong consistency.
func (qc *QuorumCalculator) StrongConsistency() (w, r int) {
	// W + R > N ensures strong consistency
	// Common choice: W = R = (N+1)/2
	w = (qc.N + 1) / 2
	r = (qc.N + 1) / 2
	if w+r <= qc.N {
		w++
	}
	return
}

// HighAvailabilityWrite returns W and R optimized for write availability.
func (qc *QuorumCalculator) HighAvailabilityWrite() (w, r int) {
	// Low W for fast writes, high R for reads
	return 1, qc.N
}

// HighAvailabilityRead returns W and R optimized for read availability.
func (qc *QuorumCalculator) HighAvailabilityRead() (w, r int) {
	// High W for writes, low R for reads
	return qc.N, 1
}

// EventualConsistency returns W and R for eventual consistency.
func (qc *QuorumCalculator) EventualConsistency() (w, r int) {
	// W + R <= N allows for eventual consistency
	return 1, 1
}

// Custom returns W and R if valid, otherwise adjusts.
func (qc *QuorumCalculator) Custom(w, r int) (int, int, bool) {
	if w < 1 {
		w = 1
	}
	if r < 1 {
		r = 1
	}
	if w > qc.N {
		w = qc.N
	}
	if r > qc.N {
		r = qc.N
	}

	strong := w+r > qc.N
	return w, r, strong
}

// IsStronglyConsistent checks if given W and R provide strong consistency.
func (qc *QuorumCalculator) IsStronglyConsistent(w, r int) bool {
	return w+r > qc.N
}
