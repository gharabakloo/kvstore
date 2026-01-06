package replication

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestReadRepairBasic tests basic read repair functionality
func TestReadRepairBasic(t *testing.T) {
	// Setup: 3 nodes, R=2, W=2
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = true
	config.ReadRepairChance = 1.0 // Always repair

	coord := NewCoordinator(config, client, selector, "node1")

	// Write initial value to node1 and node2
	key := []byte("test-key")
	value := []byte("initial-value")
	
	v1 := &VersionedValue{
		Value:     value,
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	v1.Clock.Increment("node1")

	storage.Set("node1", string(key), v1)
	storage.Set("node2", string(key), v1)
	// node3 is stale (no value)

	// Perform read - should trigger repair
	result, err := coord.Read(context.Background(), key)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if string(result.Value) != string(value) {
		t.Errorf("Expected value %s, got %s", value, result.Value)
	}

	// Wait for read repair to complete
	time.Sleep(100 * time.Millisecond)

	// Verify node3 was repaired
	node3Value := storage.Get("node3", string(key))
	if node3Value == nil {
		t.Fatal("node3 was not repaired")
	}

	if string(node3Value.Value) != string(value) {
		t.Errorf("node3 has wrong value: %s", node3Value.Value)
	}

	// Check metrics
	stats := coord.Stats()
	if stats.ReadRepairs != 1 {
		t.Errorf("Expected 1 read repair, got %d", stats.ReadRepairs)
	}
	if stats.RepairedNodes != 1 {
		t.Errorf("Expected 1 repaired node, got %d", stats.RepairedNodes)
	}
}

// TestReadRepairWithMultipleStaleNodes tests repairing multiple stale replicas
func TestReadRepairWithMultipleStaleNodes(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3", "node4", "node5"}}

	config := DefaultReplicationConfig()
	config.ReplicationFactor = 5
	config.ReadQuorum = 3
	config.ReadRepair = true

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup: node1 and node2 have latest value
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest-value"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)

	// node3, node4, node5 have stale value
	stale := &VersionedValue{
		Value:     []byte("stale-value"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().Add(-1 * time.Hour).UnixNano(),
	}

	storage.Set("node3", string(key), stale)
	storage.Set("node4", string(key), stale)
	storage.Set("node5", string(key), stale)

	// Perform read
	result, err := coord.Read(context.Background(), key)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if string(result.Value) != "latest-value" {
		t.Errorf("Got wrong value: %s", result.Value)
	}

	// Wait for repairs
	time.Sleep(200 * time.Millisecond)

	// Verify all stale nodes were repaired
	for _, nodeID := range []string{"node3", "node4", "node5"} {
		nodeValue := storage.Get(nodeID, string(key))
		if nodeValue == nil {
			t.Errorf("%s was not repaired", nodeID)
			continue
		}
		if string(nodeValue.Value) != "latest-value" {
			t.Errorf("%s has wrong value: %s", nodeID, nodeValue.Value)
		}
	}

	// Check metrics
	stats := coord.Stats()
	if stats.ReadRepairs != 1 {
		t.Errorf("Expected 1 read repair operation, got %d", stats.ReadRepairs)
	}
	if stats.RepairedNodes != 3 {
		t.Errorf("Expected 3 repaired nodes, got %d", stats.RepairedNodes)
	}
}

// TestReadRepairDisabled tests that repair doesn't run when disabled
func TestReadRepairDisabled(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = false // Disabled

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup: node1 has value, node2 and node3 are stale
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)
	// node3 is missing

	// Perform read
	_, err := coord.Read(context.Background(), key)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	// Wait a bit
	time.Sleep(100 * time.Millisecond)

	// Verify node3 was NOT repaired
	node3Value := storage.Get("node3", string(key))
	if node3Value != nil {
		t.Error("node3 should not have been repaired when read repair is disabled")
	}

	// Check metrics - no repairs should have happened
	stats := coord.Stats()
	if stats.ReadRepairs != 0 {
		t.Errorf("Expected 0 read repairs, got %d", stats.ReadRepairs)
	}
}

// TestReadRepairProbability tests probabilistic read repair
func TestReadRepairProbability(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = true
	config.ReadRepairChance = 0.0 // Never repair

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup stale replica
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)

	// Perform multiple reads
	for i := 0; i < 10; i++ {
		coord.Read(context.Background(), key)
	}

	// Wait
	time.Sleep(100 * time.Millisecond)

	// With 0% chance, no repairs should happen
	stats := coord.Stats()
	if stats.ReadRepairs != 0 {
		t.Errorf("Expected 0 read repairs with 0%% chance, got %d", stats.ReadRepairs)
	}
}

// TestReadRepairWithFailures tests read repair with failing nodes
func TestReadRepairWithFailures(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{
		storage: storage,
		failWrites: map[string]bool{
			"node3": true, // node3 will fail writes (but succeed reads)
		},
	}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = true

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)
	// node3 is stale and will fail repair

	// Perform read
	coord.Read(context.Background(), key)

	// Wait for repair attempt
	time.Sleep(100 * time.Millisecond)

	// Check metrics - should have 1 failure
	stats := coord.Stats()
	if stats.RepairFailures != 1 {
		t.Errorf("Expected 1 repair failure, got %d", stats.RepairFailures)
	}
	if stats.RepairedNodes != 0 {
		t.Errorf("Expected 0 successful repairs, got %d", stats.RepairedNodes)
	}
	if stats.RepairSuccessRate != 0.0 {
		t.Errorf("Expected 0%% success rate, got %.2f", stats.RepairSuccessRate)
	}
}

// TestReadRepairVectorClockComparison tests proper staleness detection with vector clocks
func TestReadRepairVectorClockComparison(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = true

	coord := NewCoordinator(config, client, selector, "node1")

	key := []byte("test-key")

	// Create two versions with different vector clocks
	v1 := &VersionedValue{
		Value:     []byte("v1"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	v1.Clock.Increment("node1")

	v2 := &VersionedValue{
		Value:     []byte("v2"),
		Clock:     v1.Clock.Clone(),
		Timestamp: time.Now().UnixNano(),
	}
	v2.Clock.Increment("node2")

	// node1 and node2 have v2 (latest), node3 has v1 (stale)
	storage.Set("node1", string(key), v2)
	storage.Set("node2", string(key), v2)
	storage.Set("node3", string(key), v1)

	// Read
	result, err := coord.Read(context.Background(), key)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if string(result.Value) != "v2" {
		t.Errorf("Expected v2, got %s", result.Value)
	}

	// Wait for repair
	time.Sleep(100 * time.Millisecond)

	// Verify node3 was repaired
	node3Value := storage.Get("node3", string(key))
	if node3Value == nil {
		t.Fatal("node3 was not repaired")
	}

	if string(node3Value.Value) != "v2" {
		t.Errorf("node3 has wrong value: %s", node3Value.Value)
	}
}

// TestReadRepairConcurrent tests read repair under concurrent reads
func TestReadRepairConcurrent(t *testing.T) {
	storage := NewMockStorage()
	client := &MockReplicaClient{storage: storage}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadRepair = true

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)
	// node3 is stale

	// Perform concurrent reads
	var wg sync.WaitGroup
	numReads := 100
	wg.Add(numReads)

	for i := 0; i < numReads; i++ {
		go func() {
			defer wg.Done()
			coord.Read(context.Background(), key)
		}()
	}

	wg.Wait()
	time.Sleep(200 * time.Millisecond)

	// node3 should be repaired
	node3Value := storage.Get("node3", string(key))
	if node3Value == nil {
		t.Fatal("node3 was not repaired")
	}

	// Multiple repair operations may have been triggered
	stats := coord.Stats()
	if stats.ReadRepairs == 0 {
		t.Error("Expected at least one read repair operation")
	}
}

// MockStorage provides thread-safe in-memory storage for testing
type MockStorage struct {
	mu   sync.RWMutex
	data map[string]map[string]*VersionedValue // nodeID -> key -> value
}

func NewMockStorage() *MockStorage {
	return &MockStorage{
		data: make(map[string]map[string]*VersionedValue),
	}
}

func (s *MockStorage) Set(nodeID, key string, value *VersionedValue) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.data[nodeID] == nil {
		s.data[nodeID] = make(map[string]*VersionedValue)
	}
	s.data[nodeID][key] = value
}

func (s *MockStorage) Get(nodeID, key string) *VersionedValue {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.data[nodeID] == nil {
		return nil
	}
	return s.data[nodeID][key]
}

// MockReplicaClient implements ReplicaClient for testing
type MockReplicaClient struct {
	storage    *MockStorage
	failNodes  map[string]bool // nodes that should fail all operations
	failWrites map[string]bool // nodes that should fail only writes
}

func (m *MockReplicaClient) Get(ctx context.Context, nodeID string, key []byte) (*VersionedValue, error) {
	if m.failNodes[nodeID] {
		return nil, context.DeadlineExceeded
	}

	value := m.storage.Get(nodeID, string(key))
	if value == nil {
		return nil, nil // Key not found is not an error
	}
	return value, nil
}

func (m *MockReplicaClient) Put(ctx context.Context, nodeID string, key []byte, value *VersionedValue) error {
	if m.failNodes[nodeID] || m.failWrites[nodeID] {
		return context.DeadlineExceeded
	}

	m.storage.Set(nodeID, string(key), value)
	return nil
}

func (m *MockReplicaClient) Delete(ctx context.Context, nodeID string, key []byte, clock *VectorClock) error {
	if m.failNodes[nodeID] || m.failWrites[nodeID] {
		return context.DeadlineExceeded
	}

	tombstone := &VersionedValue{
		Clock:     clock,
		Timestamp: time.Now().UnixNano(),
		Tombstone: true,
	}
	m.storage.Set(nodeID, string(key), tombstone)
	return nil
}

func (m *MockReplicaClient) IsAvailable(nodeID string) bool {
	return !m.failNodes[nodeID]
}

// MockNodeSelector implements NodeSelector for testing
type MockNodeSelector struct {
	nodes []string
}

func (m *MockNodeSelector) SelectNodes(key []byte, n int) []string {
	if n > len(m.nodes) {
		n = len(m.nodes)
	}
	return m.nodes[:n]
}

func (m *MockNodeSelector) SelectNodesExcluding(key []byte, n int, exclude map[string]bool) []string {
	var result []string
	for _, node := range m.nodes {
		if !exclude[node] {
			result = append(result, node)
			if len(result) >= n {
				break
			}
		}
	}
	return result
}

// TestReadRepairTriggersOnEarlyQuorum tests that read repair is triggered
// even when quorum is met before all responses arrive.
// This was a bug where read repair only ran if all responses were collected.
func TestReadRepairTriggersOnEarlyQuorum(t *testing.T) {
	storage := NewMockStorage()
	
	// Create a client that delays node3's response
	client := &DelayedMockReplicaClient{
		storage: storage,
		delays: map[string]time.Duration{
			"node3": 200 * time.Millisecond, // node3 responds slowly
		},
	}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3"}}

	config := DefaultReplicationConfig()
	config.ReadQuorum = 2 // Quorum met with 2 responses
	config.ReadRepair = true
	config.ReadRepairChance = 1.0
	config.ReadTimeout = 5 * time.Second

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup: node1 and node2 have latest value, node3 has stale value
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest-value"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	stale := &VersionedValue{
		Value:     []byte("stale-value"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().Add(-1 * time.Hour).UnixNano(),
	}

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)
	storage.Set("node3", string(key), stale) // Stale!

	// Read - node1 and node2 respond fast, quorum met
	// node3 responds slowly but should still be repaired
	start := time.Now()
	result, err := coord.Read(context.Background(), key)
	readDuration := time.Since(start)

	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if string(result.Value) != "latest-value" {
		t.Errorf("Expected latest-value, got %s", result.Value)
	}

	// Read should complete quickly (not waiting for slow node3)
	if readDuration > 100*time.Millisecond {
		t.Errorf("Read took too long: %v (should return as soon as quorum met)", readDuration)
	}

	// Wait for background repair to complete
	// (collectRemainingAndRepair waits for node3, then repairs)
	time.Sleep(500 * time.Millisecond)

	// Verify node3 was repaired even though quorum was met early
	node3Value := storage.Get("node3", string(key))
	if node3Value == nil {
		t.Fatal("node3 was not repaired (read repair not triggered on early quorum)")
	}

	if string(node3Value.Value) != "latest-value" {
		t.Errorf("node3 has wrong value after repair: %s", node3Value.Value)
	}

	// Check metrics
	stats := coord.Stats()
	if stats.ReadRepairs == 0 {
		t.Error("Expected at least 1 read repair operation")
	}
	if stats.RepairedNodes == 0 {
		t.Error("Expected at least 1 repaired node")
	}
}

// TestReadRepairCollectsLateResponses tests that late responses are collected
// and included in read repair decisions.
func TestReadRepairCollectsLateResponses(t *testing.T) {
	storage := NewMockStorage()
	
	// node3 and node4 respond slowly
	client := &DelayedMockReplicaClient{
		storage: storage,
		delays: map[string]time.Duration{
			"node3": 100 * time.Millisecond,
			"node4": 150 * time.Millisecond,
		},
	}
	selector := &MockNodeSelector{nodes: []string{"node1", "node2", "node3", "node4"}}

	config := DefaultReplicationConfig()
	config.ReplicationFactor = 4
	config.ReadQuorum = 2
	config.ReadRepair = true
	config.ReadRepairChance = 1.0

	coord := NewCoordinator(config, client, selector, "node1")

	// Setup: node1, node2 have latest; node3, node4 have stale
	key := []byte("test-key")
	latest := &VersionedValue{
		Value:     []byte("latest"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().UnixNano(),
	}
	latest.Clock.Increment("node1")

	stale := &VersionedValue{
		Value:     []byte("stale"),
		Clock:     NewVectorClock(),
		Timestamp: time.Now().Add(-1 * time.Hour).UnixNano(),
	}

	storage.Set("node1", string(key), latest)
	storage.Set("node2", string(key), latest)
	storage.Set("node3", string(key), stale)
	storage.Set("node4", string(key), stale)

	// Read
	_, err := coord.Read(context.Background(), key)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	// Wait for all repairs
	time.Sleep(700 * time.Millisecond)

	// Both slow nodes should be repaired
	for _, nodeID := range []string{"node3", "node4"} {
		nodeValue := storage.Get(nodeID, string(key))
		if nodeValue == nil {
			t.Errorf("%s was not repaired", nodeID)
			continue
		}
		if string(nodeValue.Value) != "latest" {
			t.Errorf("%s has wrong value: %s", nodeID, nodeValue.Value)
		}
	}

	stats := coord.Stats()
	if stats.RepairedNodes < 2 {
		t.Errorf("Expected at least 2 repaired nodes, got %d", stats.RepairedNodes)
	}
}

// DelayedMockReplicaClient adds configurable delays to responses
type DelayedMockReplicaClient struct {
	storage   *MockStorage
	delays    map[string]time.Duration
	failNodes map[string]bool
}

func (m *DelayedMockReplicaClient) Get(ctx context.Context, nodeID string, key []byte) (*VersionedValue, error) {
	// Apply delay if configured
	if delay, ok := m.delays[nodeID]; ok {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if m.failNodes[nodeID] {
		return nil, context.DeadlineExceeded
	}

	value := m.storage.Get(nodeID, string(key))
	if value == nil {
		return nil, nil
	}
	return value, nil
}

func (m *DelayedMockReplicaClient) Put(ctx context.Context, nodeID string, key []byte, value *VersionedValue) error {
	if m.failNodes[nodeID] {
		return context.DeadlineExceeded
	}
	m.storage.Set(nodeID, string(key), value)
	return nil
}

func (m *DelayedMockReplicaClient) Delete(ctx context.Context, nodeID string, key []byte, clock *VectorClock) error {
	if m.failNodes[nodeID] {
		return context.DeadlineExceeded
	}
	tombstone := &VersionedValue{
		Clock:     clock,
		Timestamp: time.Now().UnixNano(),
		Tombstone: true,
	}
	m.storage.Set(nodeID, string(key), tombstone)
	return nil
}

func (m *DelayedMockReplicaClient) IsAvailable(nodeID string) bool {
	return !m.failNodes[nodeID]
}
