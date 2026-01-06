// Package hintedhandoff implements hinted handoff for temporary failure handling.
// Hinted handoff is used when a write cannot reach its intended replica due to
// temporary failure. The write is stored as a "hint" and delivered when the
// node recovers.
package hintedhandoff

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

var (
	ErrHintStoreClosed = errors.New("hint store is closed")
	ErrHintExpired     = errors.New("hint has expired")
	ErrMaxHintsReached = errors.New("max hints per node reached")
)

// Hint represents a hinted write for a failed node.
type Hint struct {
	ID           uint64 `json:"id"`
	TargetNodeID string `json:"target_node_id"` // Original destination node
	Key          []byte `json:"key"`
	Value        []byte `json:"value"`
	Timestamp    int64  `json:"timestamp"`
	TTL          int64  `json:"ttl,omitempty"`
	CreatedAt    int64  `json:"created_at"`
	Attempts     int    `json:"attempts"`
	LastAttempt  int64  `json:"last_attempt,omitempty"`
}

// IsExpired checks if the hint has expired.
func (h *Hint) IsExpired(retention time.Duration) bool {
	return time.Since(time.Unix(0, h.CreatedAt)) > retention
}

// Size returns the approximate size in bytes.
func (h *Hint) Size() int64 {
	return int64(len(h.Key) + len(h.Value) + 100) // Overhead for metadata
}

// HintStore manages hints for failed nodes.
type HintStore struct {
	dir             string
	maxHintsPerNode int
	retention       time.Duration

	hints     map[string][]*Hint // By target node ID
	hintsByID map[uint64]*Hint
	nextID    uint64
	totalSize int64

	mu     sync.RWMutex
	closed atomic.Bool

	// Persistence with debouncing
	dirty       atomic.Bool   // Tracks if there are unpersisted changes
	persistCh   chan struct{} // Signal to wake up persist worker
	closeCh     chan struct{}
	wg          sync.WaitGroup
	debounceMs  int64        // Minimum ms between persists
	lastPersist atomic.Int64 // Unix ms of last persist
}

// HintStoreConfig holds hint store configuration.
type HintStoreConfig struct {
	Dir             string
	MaxHintsPerNode int
	Retention       time.Duration
	PersistInterval time.Duration
	DebounceMs      int64 // Minimum milliseconds between persists (default: 500ms)
}

// DefaultHintStoreConfig returns default configuration.
func DefaultHintStoreConfig(dir string) HintStoreConfig {
	return HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 10000,
		Retention:       72 * time.Hour,
		PersistInterval: 30 * time.Second,
		DebounceMs:      500, // Batch writes within 500ms window
	}
}

// NewHintStore creates a new hint store.
func NewHintStore(cfg HintStoreConfig) (*HintStore, error) {
	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, fmt.Errorf("create hint dir: %w", err)
	}

	debounceMs := cfg.DebounceMs
	if debounceMs <= 0 {
		debounceMs = 500
	}

	hs := &HintStore{
		dir:             cfg.Dir,
		maxHintsPerNode: cfg.MaxHintsPerNode,
		retention:       cfg.Retention,
		hints:           make(map[string][]*Hint),
		hintsByID:       make(map[uint64]*Hint),
		persistCh:       make(chan struct{}, 1),
		closeCh:         make(chan struct{}),
		debounceMs:      debounceMs,
	}

	// Load existing hints
	if err := hs.load(); err != nil {
		return nil, fmt.Errorf("load hints: %w", err)
	}

	// Start persistence worker
	hs.wg.Add(1)
	go hs.persistWorker(cfg.PersistInterval)

	return hs, nil
}

// Store stores a hint for a failed node.
func (hs *HintStore) Store(targetNodeID string, key, value []byte, timestamp int64, ttl time.Duration) error {
	if hs.closed.Load() {
		return ErrHintStoreClosed
	}

	hs.mu.Lock()
	defer hs.mu.Unlock()

	// Check max hints
	if len(hs.hints[targetNodeID]) >= hs.maxHintsPerNode {
		return ErrMaxHintsReached
	}

	hint := &Hint{
		ID:           atomic.AddUint64(&hs.nextID, 1),
		TargetNodeID: targetNodeID,
		Key:          append([]byte{}, key...),
		Value:        append([]byte{}, value...),
		Timestamp:    timestamp,
		TTL:          int64(ttl),
		CreatedAt:    time.Now().UnixNano(),
	}

	hs.hints[targetNodeID] = append(hs.hints[targetNodeID], hint)
	hs.hintsByID[hint.ID] = hint
	hs.totalSize += hint.Size()

	log.Debug("[HINTED-HANDOFF] Stored hint for node %s (key=%s, total hints=%d)",
		targetNodeID, string(key), len(hs.hints[targetNodeID]))

	// Mark dirty and signal persist worker (non-blocking)
	hs.markDirty()

	return nil
}

// GetHintsForNode returns all hints for a target node.
func (hs *HintStore) GetHintsForNode(targetNodeID string) []*Hint {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	hints := hs.hints[targetNodeID]
	result := make([]*Hint, 0, len(hints))

	for _, h := range hints {
		if !h.IsExpired(hs.retention) {
			result = append(result, h)
		}
	}

	return result
}

// GetHintsByNodes returns hints grouped by target node.
func (hs *HintStore) GetHintsByNodes() map[string][]*Hint {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	result := make(map[string][]*Hint)
	for nodeID, hints := range hs.hints {
		validHints := make([]*Hint, 0)
		for _, h := range hints {
			if !h.IsExpired(hs.retention) {
				validHints = append(validHints, h)
			}
		}
		if len(validHints) > 0 {
			result[nodeID] = validHints
		}
	}

	return result
}

// GetNodesWithHints returns the list of node IDs that have pending hints.
func (hs *HintStore) GetNodesWithHints() []string {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	nodes := make([]string, 0, len(hs.hints))
	for nodeID, hints := range hs.hints {
		if len(hints) > 0 {
			nodes = append(nodes, nodeID)
		}
	}
	return nodes
}

// Remove removes a hint by ID.
func (hs *HintStore) Remove(id uint64) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hint, ok := hs.hintsByID[id]
	if !ok {
		return
	}

	// Remove from hints slice
	nodeHints := hs.hints[hint.TargetNodeID]
	for i, h := range nodeHints {
		if h.ID == id {
			hs.hints[hint.TargetNodeID] = append(nodeHints[:i], nodeHints[i+1:]...)
			break
		}
	}

	// Clean up empty entries
	if len(hs.hints[hint.TargetNodeID]) == 0 {
		delete(hs.hints, hint.TargetNodeID)
	}

	hs.totalSize -= hint.Size()
	delete(hs.hintsByID, id)
}

// RemoveForNode removes all hints for a target node.
func (hs *HintStore) RemoveForNode(targetNodeID string) int {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hints := hs.hints[targetNodeID]
	count := len(hints)

	for _, h := range hints {
		hs.totalSize -= h.Size()
		delete(hs.hintsByID, h.ID)
	}

	delete(hs.hints, targetNodeID)
	return count
}

// MarkAttempt marks that a delivery attempt was made.
func (hs *HintStore) MarkAttempt(id uint64) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	if hint, ok := hs.hintsByID[id]; ok {
		hint.Attempts++
		hint.LastAttempt = time.Now().UnixNano()
	}
}

// Cleanup removes expired hints.
func (hs *HintStore) Cleanup() int {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	removed := 0
	for nodeID, hints := range hs.hints {
		validHints := make([]*Hint, 0, len(hints))
		for _, h := range hints {
			if h.IsExpired(hs.retention) {
				hs.totalSize -= h.Size()
				delete(hs.hintsByID, h.ID)
				removed++
			} else {
				validHints = append(validHints, h)
			}
		}
		if len(validHints) > 0 {
			hs.hints[nodeID] = validHints
		} else {
			delete(hs.hints, nodeID)
		}
	}

	return removed
}

// Stats returns hint store statistics.
type HintStoreStats struct {
	TotalHints  int
	TotalSize   int64
	NodeCount   int
	HintsByNode map[string]int
	OldestHint  time.Time
	NewestHint  time.Time
}

func (hs *HintStore) Stats() HintStoreStats {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	stats := HintStoreStats{
		TotalSize:   hs.totalSize,
		NodeCount:   len(hs.hints),
		HintsByNode: make(map[string]int),
	}

	var oldest, newest int64

	for nodeID, hints := range hs.hints {
		stats.TotalHints += len(hints)
		stats.HintsByNode[nodeID] = len(hints)

		for _, h := range hints {
			if oldest == 0 || h.CreatedAt < oldest {
				oldest = h.CreatedAt
			}
			if h.CreatedAt > newest {
				newest = h.CreatedAt
			}
		}
	}

	if oldest > 0 {
		stats.OldestHint = time.Unix(0, oldest)
	}
	if newest > 0 {
		stats.NewestHint = time.Unix(0, newest)
	}

	return stats
}

// persist saves hints to disk.
func (hs *HintStore) persist() error {
	hs.mu.RLock()
	hints := make([]*Hint, 0, len(hs.hintsByID))
	for _, h := range hs.hintsByID {
		hints = append(hints, h)
	}
	nextID := hs.nextID
	hs.mu.RUnlock()

	// Sort by ID for consistent ordering
	sort.Slice(hints, func(i, j int) bool {
		return hints[i].ID < hints[j].ID
	})

	path := filepath.Join(hs.dir, "hints.dat")
	tmpPath := path + ".tmp"

	file, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	defer file.Close()

	// Write header
	header := make([]byte, 16)
	binary.BigEndian.PutUint64(header[0:8], nextID)
	binary.BigEndian.PutUint64(header[8:16], uint64(len(hints)))
	if _, err := file.Write(header); err != nil {
		return err
	}

	// Write hints
	for _, h := range hints {
		data, err := json.Marshal(h)
		if err != nil {
			return err
		}

		lenBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(lenBuf, uint32(len(data)))
		if _, err := file.Write(lenBuf); err != nil {
			return err
		}
		if _, err := file.Write(data); err != nil {
			return err
		}
	}

	if err := file.Sync(); err != nil {
		return err
	}
	file.Close()

	return os.Rename(tmpPath, path)
}

// load loads hints from disk.
func (hs *HintStore) load() error {
	path := filepath.Join(hs.dir, "hints.dat")

	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()

	// Read header
	header := make([]byte, 16)
	if _, err := io.ReadFull(file, header); err != nil {
		return err
	}

	hs.nextID = binary.BigEndian.Uint64(header[0:8])
	count := binary.BigEndian.Uint64(header[8:16])

	// Read hints
	for i := uint64(0); i < count; i++ {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(file, lenBuf); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		dataLen := binary.BigEndian.Uint32(lenBuf)
		data := make([]byte, dataLen)
		if _, err := io.ReadFull(file, data); err != nil {
			return err
		}

		var hint Hint
		if err := json.Unmarshal(data, &hint); err != nil {
			continue // Skip corrupt entries
		}

		// Skip expired hints
		if hint.IsExpired(hs.retention) {
			continue
		}

		hs.hints[hint.TargetNodeID] = append(hs.hints[hint.TargetNodeID], &hint)
		hs.hintsByID[hint.ID] = &hint
		hs.totalSize += hint.Size()
	}

	return nil
}

// markDirty marks the store as having unpersisted changes and wakes up the persist worker.
func (hs *HintStore) markDirty() {
	hs.dirty.Store(true)
	// Non-blocking signal to wake up persist worker
	select {
	case hs.persistCh <- struct{}{}:
	default:
	}
}

// persistIfNeeded persists only if dirty and debounce window has passed.
// Returns true if persist was performed.
func (hs *HintStore) persistIfNeeded() bool {
	if !hs.dirty.Load() {
		return false
	}

	// Check debounce window
	nowMs := time.Now().UnixMilli()
	lastMs := hs.lastPersist.Load()
	if nowMs-lastMs < hs.debounceMs {
		return false
	}

	// Clear dirty flag before persist (new writes during persist will set it again)
	hs.dirty.Store(false)
	hs.lastPersist.Store(nowMs)

	if err := hs.persist(); err != nil {
		log.Error("[HINTED-HANDOFF] Persist error: %v", err)
		hs.dirty.Store(true) // Mark dirty again on failure
		return false
	}

	return true
}

// persistWorker handles periodic persistence with debouncing.
func (hs *HintStore) persistWorker(interval time.Duration) {
	defer hs.wg.Done()

	// Use shorter ticker for debounce checking
	debounceTicker := time.NewTicker(time.Duration(hs.debounceMs) * time.Millisecond)
	defer debounceTicker.Stop()

	// Periodic full persist as safety net
	periodicTicker := time.NewTicker(interval)
	defer periodicTicker.Stop()

	cleanupTicker := time.NewTicker(10 * time.Minute)
	defer cleanupTicker.Stop()

	for {
		select {
		case <-hs.persistCh:
			// Woken up by Store() - check if we should persist
			hs.persistIfNeeded()

		case <-debounceTicker.C:
			// Regular debounce check - persist if dirty and window passed
			hs.persistIfNeeded()

		case <-periodicTicker.C:
			// Periodic safety net - force persist if dirty
			if hs.dirty.Load() {
				hs.dirty.Store(false)
				hs.lastPersist.Store(time.Now().UnixMilli())
				hs.persist()
			}

		case <-cleanupTicker.C:
			removed := hs.Cleanup()
			if removed > 0 {
				hs.markDirty()
			}

		case <-hs.closeCh:
			// Final persist on shutdown
			if hs.dirty.Load() {
				hs.persist()
			}
			return
		}
	}
}

// Close closes the hint store.
func (hs *HintStore) Close() error {
	if hs.closed.Swap(true) {
		return nil
	}

	close(hs.closeCh)
	hs.wg.Wait()

	return nil
}

// NodeAvailabilityChecker checks if a node is available for hint delivery.
type NodeAvailabilityChecker func(nodeID string) bool

// HintedHandoff manages hint delivery to recovered nodes.
type HintedHandoff struct {
	store        *HintStore
	deliveryFunc DeliveryFunc
	isNodeAlive  NodeAvailabilityChecker // NEW: Check if node is alive before delivery
	interval     time.Duration
	maxAttempts  int

	running atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// DeliveryFunc is called to deliver a hint to a recovered node.
type DeliveryFunc func(targetNodeID string, hint *Hint) error

// HintedHandoffConfig holds hinted handoff configuration.
type HintedHandoffConfig struct {
	Store        *HintStore
	DeliveryFunc DeliveryFunc
	IsNodeAlive  NodeAvailabilityChecker // NEW: Required availability checker
	Interval     time.Duration
	MaxAttempts  int
}

// NewHintedHandoff creates a new hinted handoff manager.
func NewHintedHandoff(cfg HintedHandoffConfig) *HintedHandoff {
	return &HintedHandoff{
		store:        cfg.Store,
		deliveryFunc: cfg.DeliveryFunc,
		isNodeAlive:  cfg.IsNodeAlive,
		interval:     cfg.Interval,
		maxAttempts:  cfg.MaxAttempts,
		closeCh:      make(chan struct{}),
	}
}

// Start starts the hint delivery process.
func (hh *HintedHandoff) Start() {
	if hh.running.Swap(true) {
		return
	}

	hh.wg.Add(1)
	go hh.deliveryLoop()
}

// Stop stops the hint delivery process.
func (hh *HintedHandoff) Stop() {
	if !hh.running.Swap(false) {
		return
	}

	close(hh.closeCh)
	hh.wg.Wait()
}

// deliveryLoop handles hint delivery.
func (hh *HintedHandoff) deliveryLoop() {
	defer hh.wg.Done()

	ticker := time.NewTicker(hh.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hh.deliverHints()
		case <-hh.closeCh:
			return
		}
	}
}

// deliverHints attempts to deliver hints ONLY to nodes that are alive.
func (hh *HintedHandoff) deliverHints() {
	// Get all nodes with pending hints
	nodesWithHints := hh.store.GetNodesWithHints()
	if len(nodesWithHints) == 0 {
		return
	}

	for _, nodeID := range nodesWithHints {
		// CRITICAL: Only attempt delivery if node is alive!
		if hh.isNodeAlive != nil && !hh.isNodeAlive(nodeID) {
			// Node is still dead, skip - don't spam connection attempts
			continue
		}

		// Node is alive - try to deliver hints
		hints := hh.store.GetHintsForNode(nodeID)
		if len(hints) == 0 {
			continue
		}

		log.Debug("[HINTED-HANDOFF] Node %s is alive, attempting to deliver %d hints",
			nodeID, len(hints))

		delivered := 0
		for _, hint := range hints {
			// Skip if max attempts reached
			if hint.Attempts >= hh.maxAttempts {
				log.Warn("[HINTED-HANDOFF] Hint %d exceeded max attempts, removing", hint.ID)
				hh.store.Remove(hint.ID)
				continue
			}

			// Attempt delivery
			err := hh.deliveryFunc(nodeID, hint)
			if err == nil {
				// Success - remove hint
				hh.store.Remove(hint.ID)
				delivered++
			} else {
				// Failed - mark attempt (but don't spam, node might have died again)
				hh.store.MarkAttempt(hint.ID)
				log.Warn("[HINTED-HANDOFF] Failed to deliver hint %d to %s: %v",
					hint.ID, nodeID, err)
				break // Stop trying this node, it might be down again
			}
		}

		if delivered > 0 {
			log.Debug("[HINTED-HANDOFF] Delivered %d hints to node %s", delivered, nodeID)
		}
	}
}

// DeliverToNode delivers all hints for a specific node (called when node recovers).
// This is triggered by gossip when a node transitions back to ALIVE.
func (hh *HintedHandoff) DeliverToNode(nodeID string) (delivered, failed int) {
	hints := hh.store.GetHintsForNode(nodeID)
	if len(hints) == 0 {
		return 0, 0
	}

	log.Info("[HINTED-HANDOFF] Node %s recovered, delivering %d pending hints", nodeID, len(hints))

	for _, hint := range hints {
		err := hh.deliveryFunc(nodeID, hint)
		if err == nil {
			hh.store.Remove(hint.ID)
			delivered++
		} else {
			hh.store.MarkAttempt(hint.ID)
			failed++
		}
	}

	if failed > 0 {
		log.Warn("[HINTED-HANDOFF] Delivery to %s complete: %d delivered, %d failed",
			nodeID, delivered, failed)
	} else {
		log.Info("[HINTED-HANDOFF] Delivery to %s complete: %d delivered",
			nodeID, delivered)
	}

	return delivered, failed
}

// Store returns the underlying hint store.
func (hh *HintedHandoff) Store() *HintStore {
	return hh.store
}
