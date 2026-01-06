// Package integration provides integration tests for the distributed key-value store.
// These tests spin up multiple nodes and verify cluster behavior.
package integration

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gharabakloo/kvstore/config"
	"github.com/gharabakloo/kvstore/pkg/cluster"
)

// TestCluster manages a cluster of nodes for testing.
type TestCluster struct {
	t       *testing.T
	nodes   []*cluster.Node
	configs []*config.Config
	baseDir string
	mu      sync.Mutex
}

// NewTestCluster creates a new test cluster with the specified number of nodes.
func NewTestCluster(t *testing.T, numNodes int) *TestCluster {
	t.Helper()

	baseDir, err := os.MkdirTemp("", "kvstore-integration-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	tc := &TestCluster{
		t:       t,
		nodes:   make([]*cluster.Node, 0, numNodes),
		configs: make([]*config.Config, 0, numNodes),
		baseDir: baseDir,
	}

	// Find available ports - need 3 per node: RPC, HTTP, and Gossip
	// Gossip port = RPC port + 1000, so we need to ensure RPC ports are below 64535
	ports := findAvailablePortsInRange(t, numNodes*2, 10000, 60000)

	// Create configs for all nodes
	var seedNodes []string
	for i := 0; i < numNodes; i++ {
		cfg := tc.createNodeConfig(i, ports[i*2], ports[i*2+1])
		tc.configs = append(tc.configs, cfg)

		// All nodes except first use first node as seed
		if i > 0 {
			seedNodes = append(seedNodes, fmt.Sprintf("127.0.0.1:%d", ports[0]+1000)) // Gossip port
		}
	}

	// Set seed nodes for all non-seed nodes
	for i := 1; i < numNodes; i++ {
		tc.configs[i].SeedNodes = seedNodes[:1] // Just use first node as seed
	}

	return tc
}

// createNodeConfig creates a config for a node.
func (tc *TestCluster) createNodeConfig(index int, rpcPort, httpPort int) *config.Config {
	nodeID := fmt.Sprintf("node-%d", index)
	dataDir := filepath.Join(tc.baseDir, nodeID)

	cfg := config.DefaultConfig()
	cfg.NodeID = nodeID
	cfg.BindAddr = fmt.Sprintf("127.0.0.1:%d", rpcPort)
	cfg.HTTPAddr = fmt.Sprintf("127.0.0.1:%d", httpPort)
	cfg.DataDir = dataDir
	cfg.HintedHandoffDir = filepath.Join(dataDir, "hints")

	// Fast settings for testing
	cfg.GossipInterval = 100 * time.Millisecond
	cfg.GossipFanout = 2
	cfg.SuspectTimeout = 500 * time.Millisecond
	cfg.DeadTimeout = 2 * time.Second
	cfg.GossipSyncInterval = 1 * time.Second

	// Smaller replication for tests
	cfg.ReplicationFactor = 3
	cfg.WriteQuorum = 2
	cfg.ReadQuorum = 2
	cfg.VirtualNodes = 50

	// Fast timeouts
	cfg.ReadTimeout = 2 * time.Second
	cfg.WriteTimeout = 2 * time.Second

	// Anti-entropy settings
	cfg.AntiEntropyEnabled = true
	cfg.AntiEntropyInterval = 2 * time.Second
	cfg.MerkleTreeBuckets = 64

	// Hinted handoff
	cfg.HintedHandoffEnabled = true
	cfg.HintDeliveryInterval = 500 * time.Millisecond
	cfg.MaxHintsPerNode = 1000

	// Storage
	cfg.MemtableSize = 1024 * 1024 // 1MB for tests
	cfg.WALEnabled = true
	cfg.WALSyncMode = 1

	// Connection pool
	cfg.ConnectionPoolSize = 10

	// Circuit breaker - faster recovery for tests
	cfg.CircuitBreakerEnabled = true
	cfg.CircuitBreakerTimeout = 1 * time.Second  // Fast recovery from open state
	cfg.CircuitBreakerInterval = 2 * time.Second // Short failure window
	cfg.CircuitBreakerFailureThreshold = 3       // Open after 3 failures
	cfg.CircuitBreakerSuccessThreshold = 1       // Close after 1 success
	cfg.CircuitBreakerMaxRequests = 5            // Allow more test requests in half-open

	// Disable metrics for tests
	cfg.MetricsEnabled = false

	return cfg
}

// Start starts all nodes in the cluster.
func (tc *TestCluster) Start() error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	for i, cfg := range tc.configs {
		// Create data directory
		if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
			return fmt.Errorf("create data dir for node %d: %w", i, err)
		}
		if err := os.MkdirAll(cfg.HintedHandoffDir, 0755); err != nil {
			return fmt.Errorf("create hints dir for node %d: %w", i, err)
		}

		node, err := cluster.NewNode(cfg)
		if err != nil {
			return fmt.Errorf("create node %d: %w", i, err)
		}

		if err := node.Start(); err != nil {
			return fmt.Errorf("start node %d: %w", i, err)
		}

		tc.nodes = append(tc.nodes, node)
		tc.t.Logf("Started node %s on %s", cfg.NodeID, cfg.BindAddr)

		// Small delay between starting nodes to allow gossip to propagate
		if i < len(tc.configs)-1 {
			time.Sleep(200 * time.Millisecond)
		}
	}

	return nil
}

// WaitForCluster waits for all nodes to discover each other.
func (tc *TestCluster) WaitForCluster(timeout time.Duration) error {
	expectedNodes := len(tc.nodes)
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		allReady := true
		for _, node := range tc.nodes {
			stats := node.Stats()
			// Ring should have all nodes
			if stats.RingSize < expectedNodes {
				allReady = false
				break
			}
		}

		if allReady {
			tc.t.Logf("Cluster formed with %d nodes", expectedNodes)
			return nil
		}

		time.Sleep(100 * time.Millisecond)
	}

	// Log current state for debugging
	for i, node := range tc.nodes {
		stats := node.Stats()
		tc.t.Logf("Node %d: ring=%d, alive=%d", i, stats.RingSize, stats.AliveMembers)
	}

	return fmt.Errorf("timeout waiting for cluster to form (expected %d nodes)", expectedNodes)
}

// Stop stops all nodes and cleans up.
func (tc *TestCluster) Stop() {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	for i := len(tc.nodes) - 1; i >= 0; i-- {
		if err := tc.nodes[i].Stop(); err != nil {
			tc.t.Logf("Error stopping node %d: %v", i, err)
		}
	}

	// Clean up data directory
	if tc.baseDir != "" {
		os.RemoveAll(tc.baseDir)
	}
}

// Node returns a node by index.
func (tc *TestCluster) Node(index int) *cluster.Node {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if index < 0 || index >= len(tc.nodes) {
		return nil
	}
	return tc.nodes[index]
}

// Nodes returns all nodes.
func (tc *TestCluster) Nodes() []*cluster.Node {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return append([]*cluster.Node{}, tc.nodes...)
}

// Config returns the config for a node by index.
func (tc *TestCluster) Config(index int) *config.Config {
	if index < 0 || index >= len(tc.configs) {
		return nil
	}
	return tc.configs[index]
}

// StopNode stops a specific node (simulates failure).
func (tc *TestCluster) StopNode(index int) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if index < 0 || index >= len(tc.nodes) {
		return fmt.Errorf("invalid node index: %d", index)
	}

	if err := tc.nodes[index].Stop(); err != nil {
		return fmt.Errorf("stop node %d: %w", index, err)
	}

	// Allow time for TCP connections to fully close and release the port
	// This prevents "address already in use" errors during restart
	time.Sleep(100 * time.Millisecond)

	tc.t.Logf("Stopped node %d", index)
	return nil
}

// RestartNode restarts a previously stopped node.
func (tc *TestCluster) RestartNode(index int) error {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if index < 0 || index >= len(tc.configs) {
		return fmt.Errorf("invalid node index: %d", index)
	}

	cfg := tc.configs[index]

	// Find an alive node to use as seed for rejoining the cluster
	// This is important when node-0 (the original seed) restarts
	var seedNodes []string
	for i, otherCfg := range tc.configs {
		if i == index {
			continue // Skip self
		}
		if tc.nodes[i] != nil && tc.nodes[i].IsReady() {
			// Extract gossip port from bind address (RPC port + 1000)
			var rpcPort int
			fmt.Sscanf(otherCfg.BindAddr, "127.0.0.1:%d", &rpcPort)
			gossipAddr := fmt.Sprintf("127.0.0.1:%d", rpcPort+1000)
			seedNodes = append(seedNodes, gossipAddr)
			break // Only need one seed
		}
	}

	// Update config with dynamic seed nodes
	if len(seedNodes) > 0 {
		cfg.SeedNodes = seedNodes
		tc.t.Logf("Node %d will rejoin via seed: %s", index, seedNodes[0])
	}

	node, err := cluster.NewNode(cfg)
	if err != nil {
		return fmt.Errorf("create node %d: %w", index, err)
	}

	if err := node.Start(); err != nil {
		return fmt.Errorf("start node %d: %w", index, err)
	}

	tc.nodes[index] = node
	tc.t.Logf("Restarted node %d", index)
	return nil
}

// WaitForNodeRecovery waits for a restarted node to rejoin the cluster.
func (tc *TestCluster) WaitForNodeRecovery(index int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	expectedNodes := len(tc.nodes)

	for time.Now().Before(deadline) {
		node := tc.Node(index)
		if node == nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		stats := node.Stats()
		if stats.Ready && stats.RingSize >= expectedNodes {
			tc.t.Logf("Node %d recovered and rejoined cluster", index)
			// Give other nodes time to detect the recovery via gossip
			// and clear their stale connection pools
			time.Sleep(500 * time.Millisecond)
			return nil
		}

		time.Sleep(100 * time.Millisecond)
	}

	return fmt.Errorf("timeout waiting for node %d to recover", index)
}

// Put writes a value through a specific node.
func (tc *TestCluster) Put(nodeIndex int, key, value string) error {
	node := tc.Node(nodeIndex)
	if node == nil {
		return fmt.Errorf("node %d not found", nodeIndex)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return node.Put(ctx, []byte(key), []byte(value))
}

// Get reads a value through a specific node.
func (tc *TestCluster) Get(nodeIndex int, key string) (string, error) {
	node := tc.Node(nodeIndex)
	if node == nil {
		return "", fmt.Errorf("node %d not found", nodeIndex)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	value, err := node.Get(ctx, []byte(key))
	if err != nil {
		return "", err
	}
	return string(value), nil
}

// Delete removes a key through a specific node.
func (tc *TestCluster) Delete(nodeIndex int, key string) error {
	node := tc.Node(nodeIndex)
	if node == nil {
		return fmt.Errorf("node %d not found", nodeIndex)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return node.Delete(ctx, []byte(key))
}

// LocalGet reads directly from local storage (bypasses replication).
func (tc *TestCluster) LocalGet(nodeIndex int, key string) (string, error) {
	node := tc.Node(nodeIndex)
	if node == nil {
		return "", fmt.Errorf("node %d not found", nodeIndex)
	}

	value, err := node.LocalGet([]byte(key))
	if err != nil {
		return "", err
	}
	return string(value), nil
}

// Size returns the number of nodes.
func (tc *TestCluster) Size() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return len(tc.nodes)
}

// findAvailablePorts finds n available TCP ports.
func findAvailablePorts(t *testing.T, n int) []int {
	t.Helper()
	return findAvailablePortsInRange(t, n, 0, 0)
}

// findAvailablePortsInRange finds n available TCP ports within a specific range.
// If minPort and maxPort are 0, any available port is used.
func findAvailablePortsInRange(t *testing.T, n int, minPort, maxPort int) []int {
	t.Helper()

	ports := make([]int, n)
	listeners := make([]net.Listener, n)
	usedPorts := make(map[int]bool)

	for i := 0; i < n; i++ {
		var listener net.Listener
		var err error
		var port int

		if minPort > 0 && maxPort > 0 {
			// Find a port in the specified range using random probing
			portRange := maxPort - minPort
			maxAttempts := 100

			for attempt := 0; attempt < maxAttempts; attempt++ {
				// Use time-based seed for randomness
				port = minPort + (int(time.Now().UnixNano())+attempt*7919)%portRange

				if usedPorts[port] {
					continue
				}

				listener, err = net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
				if err == nil {
					break
				}
			}

			if listener == nil {
				t.Fatalf("Failed to find available port in range %d-%d after %d attempts", minPort, maxPort, maxAttempts)
			}
		} else {
			// Use any available port
			listener, err = net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Failed to find available port: %v", err)
			}
			port = listener.Addr().(*net.TCPAddr).Port
		}

		listeners[i] = listener
		ports[i] = port
		usedPorts[port] = true
	}

	// Close all listeners to free the ports
	for _, l := range listeners {
		l.Close()
	}

	return ports
}

// EventuallyEqual waits for a condition to become true.
func EventuallyEqual(t *testing.T, expected, actualFn func() interface{}, timeout time.Duration, msg string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastActual interface{}

	for time.Now().Before(deadline) {
		lastActual = actualFn()
		if expected() == lastActual {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Errorf("%s: expected %v, got %v (after %v)", msg, expected(), lastActual, timeout)
}

// Eventually waits for a condition to become true.
func Eventually(t *testing.T, condition func() bool, timeout time.Duration, msg string) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Errorf("%s: condition not met after %v", msg, timeout)
}

// Never asserts a condition never becomes true within the timeout.
func Never(t *testing.T, condition func() bool, timeout time.Duration, msg string) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if condition() {
			t.Errorf("%s: condition became true unexpectedly", msg)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// WaitForCircuitBreakersReset waits for all circuit breakers to be in CLOSED state.
// This is important after node recovery because hint delivery failures can re-open breakers.
func (tc *TestCluster) WaitForCircuitBreakersReset(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		allClosed := true
		for _, node := range tc.nodes {
			if node == nil {
				continue
			}
			stats := node.Stats()
			if stats.CircuitBreakerStats != nil {
				if stats.CircuitBreakerStats.Open > 0 || stats.CircuitBreakerStats.HalfOpen > 0 {
					allClosed = false
					break
				}
			}
		}

		if allClosed {
			tc.t.Logf("All circuit breakers are closed")
			return nil
		}

		time.Sleep(200 * time.Millisecond)
	}

	return fmt.Errorf("timeout waiting for circuit breakers to reset")
}

// ResetCircuitBreakers forcefully resets all circuit breakers on all nodes.
// Use this after node recovery to ensure requests can flow immediately.
func (tc *TestCluster) ResetCircuitBreakers() {
	for _, node := range tc.nodes {
		if node == nil {
			continue
		}
		node.ResetAllCircuitBreakers()
	}
	tc.t.Logf("Reset all circuit breakers")
}
