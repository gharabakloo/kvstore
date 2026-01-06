// Package cluster manages the distributed cluster node.
package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/config"
	"github.com/gharabakloo/kvstore/pkg/antientropy"
	"github.com/gharabakloo/kvstore/pkg/backup"
	"github.com/gharabakloo/kvstore/pkg/circuitbreaker"
	"github.com/gharabakloo/kvstore/pkg/connpool"
	"github.com/gharabakloo/kvstore/pkg/consistenthash"
	"github.com/gharabakloo/kvstore/pkg/gossip"
	"github.com/gharabakloo/kvstore/pkg/hintedhandoff"
	"github.com/gharabakloo/kvstore/pkg/log"
	"github.com/gharabakloo/kvstore/pkg/ratelimit"
	"github.com/gharabakloo/kvstore/pkg/replication"
	"github.com/gharabakloo/kvstore/pkg/storage"
)

// getRoutableAddress returns a routable address for the given bind address.
// If the bind address is 0.0.0.0, it uses 127.0.0.1 for local testing.
func getRoutableAddress(bindAddr string) string {
	host, port, err := net.SplitHostPort(bindAddr)
	if err != nil {
		return bindAddr
	}

	// If not binding to all interfaces, use the specified address
	if host != "0.0.0.0" && host != "" {
		return bindAddr
	}

	// For local development/testing, use localhost
	// This avoids firewall issues with external IPs
	return net.JoinHostPort("127.0.0.1", port)
}

var (
	ErrNodeNotFound = errors.New("node not found")
	ErrNodeNotReady = errors.New("node not ready")
)

// Node represents a distributed KV store node.
type Node struct {
	config *config.Config
	id     string

	// Storage
	engine *storage.Engine

	// Cluster membership
	ring   *consistenthash.Ring
	gossip *gossip.Gossip

	// Replication
	coordinator *replication.Coordinator

	// Failure handling
	hintStore     *hintedhandoff.HintStore
	handoff       *hintedhandoff.HintedHandoff
	antiEntropy   *antientropy.AntiEntropy
	aeRateLimiter *ratelimit.AntiEntropyRateLimiter

	// Backup
	backupMgr *backup.Manager

	// Networking
	rpcListener net.Listener
	rpcConns    map[string]net.Conn // DEPRECATED: kept for compatibility
	rpcMu       sync.RWMutex
	connPool    *connpool.ConnPool      // Connection pool for RPC
	circuitMgr  *circuitbreaker.Manager // Circuit breaker manager (NEW)

	// State
	ready          atomic.Bool
	shutdownCh     chan struct{}
	wg             sync.WaitGroup
	rpcWg          sync.WaitGroup        // WaitGroup for RPC connection handlers
	handoffWg      sync.WaitGroup        // WaitGroup for hinted handoff delivery goroutines
	rpcConnsActive map[net.Conn]struct{} // Track active RPC connections
	rpcConnsMu     sync.Mutex            // Protects rpcConnsActive

	// Metrics
	metrics *NodeMetrics
}

// NodeMetrics tracks node metrics.
type NodeMetrics struct {
	GetsTotal       atomic.Int64
	PutsTotal       atomic.Int64
	DeletesTotal    atomic.Int64
	ReplicatedPuts  atomic.Int64
	HintsStored     atomic.Int64
	HintsDelivered  atomic.Int64
	AntiEntropyRuns atomic.Int64
}

// NewNode creates a new cluster node.
func NewNode(cfg *config.Config) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	// Initialize connection pool
	poolConfig := connpool.DefaultConfig()
	poolConfig.MaxIdlePerHost = cfg.ConnectionPoolSize / 2
	poolConfig.MaxActivePerHost = cfg.ConnectionPoolSize
	poolConfig.DialTimeout = 5 * time.Second
	poolConfig.IdleTimeout = 90 * time.Second
	poolConfig.MaxLifetime = 5 * time.Minute
	poolConfig.HealthCheckInterval = 30 * time.Second

	// Initialize circuit breaker manager
	cbConfig := circuitbreaker.Config{
		MaxRequests:      cfg.CircuitBreakerMaxRequests,
		Interval:         cfg.CircuitBreakerInterval,
		Timeout:          cfg.CircuitBreakerTimeout,
		FailureThreshold: cfg.CircuitBreakerFailureThreshold,
		SuccessThreshold: cfg.CircuitBreakerSuccessThreshold,
		OnStateChange: func(from, to circuitbreaker.State) {
			log.Warn("[CIRCUIT-BREAKER] State changed: %v -> %v", from, to)
		},
	}

	node := &Node{
		config:         cfg,
		id:             cfg.NodeID,
		ring:           consistenthash.NewRing(cfg.VirtualNodes, nil),
		rpcConns:       make(map[string]net.Conn),
		rpcConnsActive: make(map[net.Conn]struct{}),
		connPool:       connpool.New(poolConfig),
		circuitMgr:     circuitbreaker.NewManager(cbConfig),
		shutdownCh:     make(chan struct{}),
		metrics:        &NodeMetrics{},
	}

	// Initialize storage engine
	// Convert compaction strategy string to type
	compactionStrategy := storage.LeveledCompaction
	switch cfg.CompactionStrategy {
	case "size-tiered":
		compactionStrategy = storage.SizeTieredCompaction
	case "universal":
		compactionStrategy = storage.UniversalCompaction
	case "fifo":
		compactionStrategy = storage.FIFOCompaction
	}

	engineCfg := &storage.EngineConfig{
		Dir:                  cfg.DataDir,
		MemtableSize:         cfg.MemtableSize,
		WALSyncMode:          storage.WALSyncMode(cfg.WALSyncMode),
		BlockCacheSize:       cfg.BlockCacheSize,
		UsePrefixCompression: cfg.UsePrefixCompression,
		CompactionStrategy:   compactionStrategy,
	}
	engine, err := storage.NewEngine(engineCfg)
	if err != nil {
		return nil, fmt.Errorf("create storage engine: %w", err)
	}
	node.engine = engine

	// Initialize gossip
	// Extract host and port from bind address
	gossipHost := "0.0.0.0"
	gossipPort := 7946 // Default gossip port
	if host, portStr, err := net.SplitHostPort(cfg.BindAddr); err == nil {
		if host != "" {
			gossipHost = host
		}
		// Derive gossip port from bind port (bind port + 1000)
		var bindPort int
		if _, err := fmt.Sscanf(portStr, "%d", &bindPort); err == nil {
			gossipPort = bindPort + 1000
		}
	}
	gossipCfg := gossip.GossipConfig{
		BindAddr:       gossipHost,
		BindPort:       gossipPort,
		SeedNodes:      cfg.SeedNodes,
		GossipInterval: cfg.GossipInterval,
		GossipFanout:   cfg.GossipFanout,
		SuspectTimeout: cfg.SuspectTimeout,
		DeadTimeout:    cfg.DeadTimeout,
		SyncInterval:   cfg.GossipSyncInterval,
	}
	g, err := gossip.New(cfg.NodeID, gossipCfg)
	if err != nil {
		return nil, fmt.Errorf("create gossip: %w", err)
	}
	node.gossip = g

	// Store RPC address in gossip metadata so other nodes can find us
	// Use routable address (converts 0.0.0.0 to a real IP)
	routableAddr := getRoutableAddress(cfg.BindAddr)
	g.SetMetadata("rpc_addr", routableAddr)

	// Initialize hinted handoff
	if cfg.HintedHandoffEnabled {
		hintCfg := hintedhandoff.HintStoreConfig{
			Dir:             cfg.HintedHandoffDir,
			MaxHintsPerNode: cfg.MaxHintsPerNode,
			Retention:       cfg.HintRetentionPeriod,
			PersistInterval: 30 * time.Second,
		}
		hintStore, err := hintedhandoff.NewHintStore(hintCfg)
		if err != nil {
			return nil, fmt.Errorf("create hint store: %w", err)
		}
		node.hintStore = hintStore

		node.handoff = hintedhandoff.NewHintedHandoff(hintedhandoff.HintedHandoffConfig{
			Store:        hintStore,
			DeliveryFunc: node.deliverHint,
			IsNodeAlive:  node.isNodeAlive, // Check if node is alive before delivering hints
			Interval:     cfg.HintDeliveryInterval,
			MaxAttempts:  10,
		})
	}

	// Initialize replication coordinator
	replicaCfg := replication.ReplicationConfig{
		ReplicationFactor: cfg.ReplicationFactor,
		WriteQuorum:       cfg.WriteQuorum,
		ReadQuorum:        cfg.ReadQuorum,
		WriteTimeout:      cfg.WriteTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		SloppyQuorum:      cfg.HintedHandoffEnabled,
	}
	replicaClient := &nodeReplicaClient{node: node}
	node.coordinator = replication.NewCoordinator(replicaCfg, replicaClient, node, cfg.NodeID)

	// Initialize anti-entropy
	if cfg.AntiEntropyEnabled {
		aeCfg := antientropy.MerkleTreeConfig{
			Buckets: cfg.MerkleTreeBuckets,
		}
		node.antiEntropy = antientropy.NewAntiEntropy(aeCfg, node, node.syncBucket)

		// Initialize anti-entropy rate limiter
		rlCfg := ratelimit.DefaultAntiEntropyRateLimiterConfig()
		rlCfg.Enabled = cfg.AntiEntropyRateLimitEnabled
		rlCfg.BucketsPerSecond = cfg.AntiEntropyBucketsPerSecond
		rlCfg.EntriesPerSecond = cfg.AntiEntropyEntriesPerSecond
		rlCfg.BytesPerSecond = cfg.AntiEntropyBytesPerSecond
		rlCfg.MaxConcurrentSyncs = cfg.AntiEntropyMaxConcurrentSyncs
		node.aeRateLimiter = ratelimit.NewAntiEntropyRateLimiter(rlCfg)
	}

	// Initialize backup manager
	node.backupMgr = backup.NewManager(cfg.NodeID, cfg.DataDir)

	return node, nil
}

// Start starts the node.
func (n *Node) Start() error {
	// Add self to ring with routable address
	routableAddr := getRoutableAddress(n.config.BindAddr)
	log.Info("[CLUSTER] Starting node %s (bind=%s, routable=%s)",
		n.id, n.config.BindAddr, routableAddr)

	selfNode := &consistenthash.Node{
		ID:      n.id,
		Address: routableAddr,
	}
	n.ring.AddNode(selfNode)

	// Start gossip
	if err := n.gossip.Start(); err != nil {
		return fmt.Errorf("start gossip: %w", err)
	}

	// Set up gossip event handlers
	n.gossip.OnJoin(n.handleNodeJoin)
	n.gossip.OnLeave(n.handleNodeLeave)
	n.gossip.OnFail(n.handleNodeFail)

	// Start RPC listener
	listener, err := net.Listen("tcp", n.config.BindAddr)
	if err != nil {
		// Clean up gossip since it was started
		n.gossip.Stop()
		return fmt.Errorf("listen tcp: %w", err)
	}
	n.rpcListener = listener

	// Start workers
	n.wg.Add(3)
	go n.rpcServer()
	go n.eventLoop()
	go n.maintenanceLoop()

	// Start hinted handoff
	if n.handoff != nil {
		n.handoff.Start()
	}

	n.ready.Store(true)
	return nil
}

// waitWithTimeout waits for a WaitGroup with a timeout.
// Returns true if completed, false if timed out.
func waitWithTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Stop stops the node.
func (n *Node) Stop() error {
	if !n.ready.Swap(false) {
		return nil
	}

	close(n.shutdownCh)

	// Stop components
	if n.handoff != nil {
		n.handoff.Stop()
	}
	if n.hintStore != nil {
		n.hintStore.Close()
	}
	n.gossip.Stop()

	if n.rpcListener != nil {
		n.rpcListener.Close()
	}

	// Close all active RPC connections to force handlers to exit
	// This is critical to prevent "store is closed" errors during restart
	n.rpcConnsMu.Lock()
	for conn := range n.rpcConnsActive {
		conn.Close()
	}
	n.rpcConnsMu.Unlock()

	// Close connection pool
	if n.connPool != nil {
		n.connPool.Close()
	}

	// Close RPC connections (deprecated, kept for compatibility)
	n.rpcMu.Lock()
	for _, conn := range n.rpcConns {
		conn.Close()
	}
	n.rpcMu.Unlock()

	// Wait for main workers with timeout (rpcServer, eventLoop, maintenanceLoop)
	if !waitWithTimeout(&n.wg, 30*time.Second) {
		log.Warn("[CLUSTER] Timed out waiting for main workers to stop")
	}

	// Wait for all RPC connection handlers with timeout
	if !waitWithTimeout(&n.rpcWg, 10*time.Second) {
		log.Warn("[CLUSTER] Timed out waiting for RPC handlers to stop")
	}

	// Wait for hinted handoff delivery goroutines with timeout
	if !waitWithTimeout(&n.handoffWg, 10*time.Second) {
		log.Warn("[CLUSTER] Timed out waiting for handoff deliveries to stop")
	}

	// Close storage - proceed even if some goroutines are still running
	n.engine.Close()

	return nil
}

// Get retrieves a value using quorum read.
func (n *Node) Get(ctx context.Context, key []byte) ([]byte, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	n.metrics.GetsTotal.Add(1)

	// Use coordinator for distributed read
	value, err := n.coordinator.Read(ctx, key)
	if err != nil {
		return nil, err
	}
	// Check for nil or tombstone (deleted key)
	if value == nil || value.Tombstone {
		return nil, storage.ErrKeyNotFound
	}

	return value.Value, nil
}

// Put stores a value using quorum write.
func (n *Node) Put(ctx context.Context, key, value []byte) error {
	if !n.ready.Load() {
		return ErrNodeNotReady
	}

	n.metrics.PutsTotal.Add(1)

	// Use coordinator for distributed write
	return n.coordinator.Write(ctx, key, value)
}

// Delete deletes a value using quorum write.
func (n *Node) Delete(ctx context.Context, key []byte) error {
	if !n.ready.Load() {
		return ErrNodeNotReady
	}

	n.metrics.DeletesTotal.Add(1)

	return n.coordinator.Delete(ctx, key)
}

// LocalGet retrieves a value from local storage only.
func (n *Node) LocalGet(key []byte) ([]byte, error) {
	return n.engine.Get(key)
}

// LocalPut stores a value in local storage only.
func (n *Node) LocalPut(key, value []byte) error {
	return n.engine.Put(key, value)
}

// LocalDelete deletes from local storage only.
func (n *Node) LocalDelete(key []byte) error {
	return n.engine.Delete(key)
}

// nodeReplicaClient adapts Node to the replication.ReplicaClient interface.
type nodeReplicaClient struct {
	node *Node
}

// Get implements ReplicaClient.Get
func (c *nodeReplicaClient) Get(ctx context.Context, nodeID string, key []byte) (*replication.VersionedValue, error) {
	if nodeID == c.node.id {
		entry, err := c.node.engine.GetEntry(key)
		if err != nil {
			return nil, err
		}
		if entry == nil {
			return nil, nil
		}
		return &replication.VersionedValue{
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			Clock:     replication.NewVectorClock(), // Ensure Clock is not nil
		}, nil
	}

	// Send RPC to remote node
	return c.node.rpcGet(ctx, nodeID, key)
}

// Put implements ReplicaClient.Put
func (c *nodeReplicaClient) Put(ctx context.Context, nodeID string, key []byte, value *replication.VersionedValue) error {
	if nodeID == c.node.id {
		// Handle tombstones (deletes) vs regular puts
		if value.Tombstone {
			log.Debug("[REPLICA] Local put for key=%s is a TOMBSTONE (ts=%d)", string(key), value.Timestamp)
			return c.node.engine.DeleteWithTimestamp(key, value.Timestamp)
		}
		return c.node.engine.PutWithTimestamp(key, value.Value, value.Timestamp)
	}

	// Try to send to remote node
	err := c.node.rpcPut(ctx, nodeID, key, value)
	if err != nil {
		log.Warn("[RPC] Failed to put to node %s: %v", nodeID, err)
		// Node unavailable, store hint if enabled
		if c.node.hintStore != nil {
			c.node.hintStore.Store(nodeID, key, value.Value, value.Timestamp, 0)
			c.node.metrics.HintsStored.Add(1)
		}
		return err
	}

	c.node.metrics.ReplicatedPuts.Add(1)
	return nil
}

// Delete implements ReplicaClient.Delete
func (c *nodeReplicaClient) Delete(ctx context.Context, nodeID string, key []byte, clock *replication.VectorClock) error {
	if nodeID == c.node.id {
		return c.node.engine.Delete(key)
	}
	return c.node.rpcDelete(ctx, nodeID, key)
}

// IsAvailable implements ReplicaClient.IsAvailable
func (c *nodeReplicaClient) IsAvailable(nodeID string) bool {
	if nodeID == c.node.id {
		return true
	}
	members := c.node.gossip.Members()
	for _, m := range members {
		if m.ID == nodeID && m.State == gossip.StateAlive {
			return true
		}
	}
	return false
}

// Implement NodeSelector interface

func (n *Node) SelectNodes(key []byte, num int) []string {
	nodes := n.ring.GetNodes(string(key), num)
	ids := make([]string, len(nodes))
	for i, node := range nodes {
		ids[i] = node.ID
	}
	log.Debug("[CLUSTER] SelectNodes for key=%s, num=%d: selected %v", string(key), num, ids)
	return ids
}

func (n *Node) SelectNodesExcluding(key []byte, num int, exclude map[string]bool) []string {
	nodes := n.ring.GetNodesExcluding(string(key), num, exclude)
	ids := make([]string, len(nodes))
	for i, node := range nodes {
		ids[i] = node.ID
	}
	return ids
}

// Implement StreamingDataSource interface for anti-entropy

// GetAllEntries returns all key-value entries from local storage.
// DEPRECATED: Use StreamAllEntries for large datasets.
func (n *Node) GetAllEntries() []antientropy.KeyValue {
	entries, err := n.engine.AllEntries()
	if err != nil {
		log.Error("[ANTI-ENTROPY] Error getting all entries: %v", err)
		return nil
	}

	result := make([]antientropy.KeyValue, 0, len(entries))
	for _, entry := range entries {
		result = append(result, antientropy.KeyValue{
			Key:       entry.Key,
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
		})
	}

	return result
}

// StreamAllEntries streams all entries to the callback without loading into memory.
// This is the preferred method for large datasets.
func (n *Node) StreamAllEntries(callback func(antientropy.KeyValue) error) error {
	return n.engine.StreamAllEntries(func(entry *storage.Entry) error {
		return callback(antientropy.KeyValue{
			Key:       entry.Key,
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
		})
	})
}

// GetEntriesInBucket returns entries that hash to a specific bucket.
// DEPRECATED: Use StreamEntriesInBucket for large datasets.
func (n *Node) GetEntriesInBucket(bucket int, buckets int) []antientropy.KeyValue {
	result := make([]antientropy.KeyValue, 0)

	// Use streaming to avoid loading all entries into memory
	err := n.StreamEntriesInBucket(bucket, buckets, func(kv antientropy.KeyValue) error {
		result = append(result, kv)
		return nil
	})
	if err != nil {
		log.Error("[ANTI-ENTROPY] Error streaming entries for bucket %d: %v", bucket, err)
		return nil
	}

	return result
}

// StreamEntriesInBucket streams entries that hash to a specific bucket.
// This is memory-efficient for large datasets.
func (n *Node) StreamEntriesInBucket(bucket int, buckets int, callback func(antientropy.KeyValue) error) error {
	return n.engine.StreamAllEntries(func(entry *storage.Entry) error {
		// Calculate bucket using same algorithm as Merkle tree
		h := sha256.Sum256(entry.Key)
		entryBucket := int(binary.BigEndian.Uint32(h[:4])) % buckets

		if entryBucket == bucket {
			return callback(antientropy.KeyValue{
				Key:       entry.Key,
				Value:     entry.Value,
				Timestamp: entry.Timestamp,
			})
		}
		return nil
	})
}

// Event handlers

func (n *Node) handleNodeJoin(member *gossip.Member) {
	// Get RPC address from metadata, fallback to gossip address
	rpcAddr := member.Metadata["rpc_addr"]
	if rpcAddr == "" {
		// Fallback: derive RPC address from gossip address
		// Gossip port = RPC port + 1000, so RPC port = Gossip port - 1000
		rpcPort := member.Port - 1000
		if rpcPort <= 0 {
			rpcPort = 7000 // Default RPC port
		}
		rpcAddr = fmt.Sprintf("%s:%d", member.Address, rpcPort)
	}

	node := &consistenthash.Node{
		ID:      member.ID,
		Address: rpcAddr,
	}
	n.ring.AddNode(node)
	log.Info("[CLUSTER] Node joined: %s (rpc=%s) - ring has %d nodes",
		member.ID, rpcAddr, n.ring.Size())

	// Reset circuit breaker for this node so requests can flow immediately
	// This is important when a node recovers from failure
	if n.circuitMgr != nil {
		breaker := n.circuitMgr.GetBreaker(member.ID)
		if breaker.State() != circuitbreaker.StateClosed {
			log.Debug("[CIRCUIT-BREAKER] Resetting breaker for recovered node %s", member.ID)
			breaker.Reset()
		}
	}

	// Clear stale connections from the pool for this node
	// When a node restarts, old connections are invalid and will fail
	if n.connPool != nil {
		n.connPool.RemoveHost(rpcAddr)
		log.Debug("[CONNPOOL] Cleared stale connections for recovered node %s (%s)", member.ID, rpcAddr)
	}

	// Deliver any pending hints
	if n.handoff != nil {
		n.handoffWg.Add(1)
		go func(nodeID string) {
			defer n.handoffWg.Done()
			n.handoff.DeliverToNode(nodeID)
		}(member.ID)
	}
}

func (n *Node) handleNodeLeave(member *gossip.Member) {
	n.ring.RemoveNode(member.ID)
}

func (n *Node) handleNodeFail(member *gossip.Member) {
	// Don't remove from ring immediately - might recover
	// Just stop sending requests

	// Clear connections for this node from the pool
	// This prevents the pool from holding onto dead connections
	if n.connPool != nil {
		// Get RPC address from metadata or derive it
		rpcAddr := member.Metadata["rpc_addr"]
		if rpcAddr == "" {
			rpcPort := member.Port - 1000
			if rpcPort <= 0 {
				rpcPort = 7000
			}
			rpcAddr = fmt.Sprintf("%s:%d", member.Address, rpcPort)
		}
		n.connPool.RemoveHost(rpcAddr)
		log.Debug("[CONNPOOL] Cleared connections for failed node %s (%s)", member.ID, rpcAddr)
	}
}

// isNodeAlive checks if a node is alive according to gossip.
// This is used by hinted handoff to avoid trying to deliver hints to dead nodes.
func (n *Node) isNodeAlive(nodeID string) bool {
	if nodeID == n.id {
		return true
	}
	members := n.gossip.Members()
	for _, m := range members {
		if m.ID == nodeID {
			return m.State == gossip.StateAlive
		}
	}
	return false // Unknown node
}

// deliverHint delivers a hint to a recovered node.
func (n *Node) deliverHint(targetNodeID string, hint *hintedhandoff.Hint) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	value := &replication.VersionedValue{
		Value:     hint.Value,
		Timestamp: hint.Timestamp,
	}

	replicaClient := &nodeReplicaClient{node: n}
	err := replicaClient.Put(ctx, targetNodeID, hint.Key, value)
	if err == nil {
		n.metrics.HintsDelivered.Add(1)
	}
	return err
}

// syncBucket syncs a bucket with a remote node.
func (n *Node) syncBucket(nodeID string, bucket int, entries []antientropy.KeyValue) error {
	replicaClient := &nodeReplicaClient{node: n}
	var lastErr error
	synced := 0

	// Send entries to remote node
	for _, entry := range entries {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		value := &replication.VersionedValue{
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
		}
		err := replicaClient.Put(ctx, nodeID, entry.Key, value)
		cancel() // Cancel after Put returns to clean up resources
		if err != nil {
			lastErr = err
			// Continue trying other entries
		} else {
			synced++
		}
	}

	if lastErr != nil {
		return fmt.Errorf("sync bucket %d to %s: synced %d/%d entries, last error: %w",
			bucket, nodeID, synced, len(entries), lastErr)
	}
	return nil
}

// Background workers

func (n *Node) rpcServer() {
	defer n.wg.Done()

	for {
		conn, err := n.rpcListener.Accept()
		if err != nil {
			select {
			case <-n.shutdownCh:
				return
			default:
				continue
			}
		}

		go n.handleRPCConnection(conn)
	}
}

func (n *Node) handleRPCConnection(conn net.Conn) {
	// Track this handler in the WaitGroup so Stop() can wait for us
	n.rpcWg.Add(1)
	defer n.rpcWg.Done()

	// Track this connection so Stop() can close it
	n.rpcConnsMu.Lock()
	n.rpcConnsActive[conn] = struct{}{}
	n.rpcConnsMu.Unlock()

	defer func() {
		conn.Close()
		n.rpcConnsMu.Lock()
		delete(n.rpcConnsActive, conn)
		n.rpcConnsMu.Unlock()
	}()

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	for {
		// Check if node is shutting down
		if !n.ready.Load() {
			return
		}

		var req RPCRequest
		if err := decoder.Decode(&req); err != nil {
			if err != io.EOF {
				// Log error only if not a normal close
				select {
				case <-n.shutdownCh:
					// Shutdown in progress, ignore error
				default:
					// Unexpected error - could be connection closed by peer
				}
			}
			return
		}

		// Check again before processing - node might have started shutdown
		if !n.ready.Load() {
			return
		}

		resp := n.handleRPCRequest(&req)
		if err := encoder.Encode(resp); err != nil {
			return
		}
	}
}

func (n *Node) eventLoop() {
	defer n.wg.Done()

	for {
		select {
		case event := <-n.gossip.Events():
			switch event.Type {
			case gossip.EventMemberJoin:
				n.handleNodeJoin(event.Member)
			case gossip.EventMemberLeave:
				n.handleNodeLeave(event.Member)
			case gossip.EventMemberFailed:
				n.handleNodeFail(event.Member)
			}
		case <-n.shutdownCh:
			return
		}
	}
}

func (n *Node) maintenanceLoop() {
	defer n.wg.Done()

	antiEntropyTicker := time.NewTicker(n.config.AntiEntropyInterval)
	defer antiEntropyTicker.Stop()

	for {
		select {
		case <-antiEntropyTicker.C:
			if n.antiEntropy != nil {
				n.runAntiEntropy()
			}
		case <-n.shutdownCh:
			return
		}
	}
}

func (n *Node) runAntiEntropy() {
	n.metrics.AntiEntropyRuns.Add(1)

	// Rate limit: try to acquire a sync slot
	if n.aeRateLimiter != nil && !n.aeRateLimiter.TryAcquireSync() {
		log.Debug("[ANTI-ENTROPY] Skipped - max concurrent syncs reached")
		return
	}
	if n.aeRateLimiter != nil {
		defer n.aeRateLimiter.ReleaseSync()
	}

	// Rebuild local tree
	if err := n.antiEntropy.Rebuild(); err != nil {
		log.Error("[CLUSTER] Anti-entropy rebuild failed: %v", err)
		return // Skip sync if rebuild failed
	}

	// Sync with random peer
	peers := n.gossip.AliveMembers()
	if len(peers) == 0 {
		return
	}

	// Pick random peer (excluding self)
	var peer *gossip.Member
	for i := 0; i < len(peers); i++ {
		idx := int(time.Now().UnixNano()+int64(i)) % len(peers)
		if peers[idx].ID != n.id {
			peer = peers[idx]
			break
		}
	}
	if peer == nil {
		return // No peers to sync with
	}

	log.Debug("[ANTI-ENTROPY] Starting sync with peer %s", peer.ID)

	// Step 1: Get peer's Merkle tree root for quick comparison
	remoteRoot, err := n.rpcGetMerkleRoot(peer.ID)
	if err != nil {
		log.Warn("[ANTI-ENTROPY] Failed to get Merkle root from %s: %v", peer.ID, err)
		return
	}

	localRoot := n.antiEntropy.RootHash()
	if localRoot.String() == remoteRoot {
		log.Debug("[ANTI-ENTROPY] Trees match with %s, no sync needed", peer.ID)
		return
	}

	localRootStr := localRoot.String()
	if len(localRootStr) > 16 {
		localRootStr = localRootStr[:16]
	}
	remoteRootStr := remoteRoot
	if len(remoteRootStr) > 16 {
		remoteRootStr = remoteRootStr[:16]
	}
	log.Debug("[ANTI-ENTROPY] Trees differ (local=%s, remote=%s), fetching full tree",
		localRootStr, remoteRootStr)

	// Step 2: Fetch full remote Merkle tree
	remoteTree, err := n.rpcGetMerkleTree(peer.ID)
	if err != nil {
		log.Warn("[ANTI-ENTROPY] Failed to get Merkle tree from %s: %v", peer.ID, err)
		return
	}

	// Step 3: Find differing buckets
	localTree := n.antiEntropy.LocalTree()
	diffs := localTree.Difference(remoteTree)

	if len(diffs) == 0 {
		log.Debug("[ANTI-ENTROPY] No differences found with %s", peer.ID)
		return
	}

	log.Debug("[ANTI-ENTROPY] Found %d differing buckets with %s", len(diffs), peer.ID)

	// Step 4: For each differing bucket, exchange entries (with rate limiting)
	// Use a timeout context that respects shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	for _, diff := range diffs {
		// Check if shutdown requested
		select {
		case <-n.shutdownCh:
			log.Debug("[ANTI-ENTROPY] Shutdown requested, stopping sync")
			return
		default:
		}
		// Rate limit: wait for bucket sync permission
		if n.aeRateLimiter != nil {
			if err := n.aeRateLimiter.WaitForBucket(ctx); err != nil {
				log.Debug("[ANTI-ENTROPY] Rate limit wait cancelled: %v", err)
				return
			}
		}

		// Get remote entries for this bucket
		remoteEntries, err := n.rpcGetBucket(peer.ID, diff.BucketStart, localTree.Stats().Buckets)
		if err != nil {
			log.Warn("[ANTI-ENTROPY] Failed to get bucket %d from %s: %v",
				diff.BucketStart, peer.ID, err)
			continue
		}

		// Rate limit: wait for entry transfer permission
		if n.aeRateLimiter != nil && len(remoteEntries) > 0 {
			if err := n.aeRateLimiter.WaitForEntries(ctx, len(remoteEntries)); err != nil {
				log.Debug("[ANTI-ENTROPY] Rate limit wait cancelled: %v", err)
				return
			}

			// Calculate total bytes for bandwidth limiting
			var totalBytes int64
			for _, e := range remoteEntries {
				totalBytes += int64(len(e.Key) + len(e.Value))
			}
			if err := n.aeRateLimiter.WaitForBytes(ctx, totalBytes); err != nil {
				log.Debug("[ANTI-ENTROPY] Rate limit wait cancelled: %v", err)
				return
			}
		}

		// Get local entries for this bucket
		localEntries := n.GetEntriesInBucket(diff.BucketStart, localTree.Stats().Buckets)

		// Merge remote entries into local (newer wins)
		mergedCount := 0
		for _, remoteEntry := range remoteEntries {
			localEntry, err := n.engine.GetEntry(remoteEntry.Key)
			if err != nil || localEntry == nil || remoteEntry.Timestamp > localEntry.Timestamp {
				n.engine.PutWithTimestamp(remoteEntry.Key, remoteEntry.Value, remoteEntry.Timestamp)
				mergedCount++
			}
		}

		// Send local entries to remote (let remote decide what's newer)
		if len(localEntries) > 0 {
			if err := n.rpcSyncBucket(peer.ID, diff.BucketStart, localEntries); err != nil {
				log.Warn("[ANTI-ENTROPY] Failed to sync bucket %d to %s: %v",
					diff.BucketStart, peer.ID, err)
			}
		}

		if mergedCount > 0 {
			log.Debug("[ANTI-ENTROPY] Bucket %d: merged %d entries from %s",
				diff.BucketStart, mergedCount, peer.ID)
		}
	}

	// Rebuild local tree after sync
	if err := n.antiEntropy.Rebuild(); err != nil {
		log.Error("[ANTI-ENTROPY] Post-sync rebuild failed: %v", err)
	}
	log.Debug("[ANTI-ENTROPY] Sync with %s completed", peer.ID)
}

// Anti-entropy RPC client methods

func (n *Node) rpcGetMerkleRoot(nodeID string) (string, error) {
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return "", ErrNodeNotFound
	}

	// Use pooled connection with context
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	poolConn, err := n.connPool.Get(ctx, node.Address)
	if err != nil {
		return "", fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	// Don't use defer - we need to handle connection errors properly
	var connErr error
	defer func() {
		if connErr != nil && isConnectionError(connErr) {
			log.Debug("[RPC] MERKLE_ROOT: Connection error to %s, clearing pool: %v", nodeID, connErr)
			poolConn.MarkUnusable()
			// Clear ALL connections to this host - they're likely all stale
			n.connPool.RemoveHost(node.Address)
		}
		poolConn.Close()
	}()

	conn := poolConn.Conn()
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	req := RPCRequest{Method: "merkle_root"}
	resp, err := n.sendRPC(conn, &req)
	if err != nil {
		connErr = err
		return "", err
	}
	if !resp.Success {
		return "", errors.New(resp.Error)
	}
	return resp.MerkleRoot, nil
}

func (n *Node) rpcGetMerkleTree(nodeID string) (*antientropy.MerkleTree, error) {
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return nil, ErrNodeNotFound
	}

	// Use pooled connection with context
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	poolConn, err := n.connPool.Get(ctx, node.Address)
	if err != nil {
		return nil, fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	// Don't use defer - we need to handle connection errors properly
	var connErr error
	defer func() {
		if connErr != nil && isConnectionError(connErr) {
			log.Debug("[RPC] MERKLE_TREE: Connection error to %s, clearing pool: %v", nodeID, connErr)
			poolConn.MarkUnusable()
			// Clear ALL connections to this host - they're likely all stale
			n.connPool.RemoveHost(node.Address)
		}
		poolConn.Close()
	}()

	conn := poolConn.Conn()
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	req := RPCRequest{Method: "merkle_tree"}
	resp, err := n.sendRPC(conn, &req)
	if err != nil {
		connErr = err
		return nil, err
	}
	if !resp.Success {
		return nil, errors.New(resp.Error)
	}

	tree, err := antientropy.Deserialize(resp.MerkleData)
	if err != nil {
		return nil, fmt.Errorf("deserialize tree: %w", err)
	}
	return tree, nil
}

func (n *Node) rpcGetBucket(nodeID string, bucket, buckets int) ([]antientropy.KeyValue, error) {
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return nil, ErrNodeNotFound
	}

	// Use pooled connection with context
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	poolConn, err := n.connPool.Get(ctx, node.Address)
	if err != nil {
		return nil, fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	// Don't use defer - we need to handle connection errors properly
	var connErr error
	defer func() {
		if connErr != nil && isConnectionError(connErr) {
			log.Debug("[RPC] GET_BUCKET: Connection error to %s, clearing pool: %v", nodeID, connErr)
			poolConn.MarkUnusable()
			// Clear ALL connections to this host - they're likely all stale
			n.connPool.RemoveHost(node.Address)
		}
		poolConn.Close()
	}()

	conn := poolConn.Conn()
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	req := RPCRequest{
		Method:  "get_bucket",
		Bucket:  bucket,
		Buckets: buckets,
	}
	resp, err := n.sendRPC(conn, &req)
	if err != nil {
		connErr = err
		return nil, err
	}
	if !resp.Success {
		return nil, errors.New(resp.Error)
	}
	return resp.Entries, nil
}

func (n *Node) rpcSyncBucket(nodeID string, bucket int, entries []antientropy.KeyValue) error {
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return ErrNodeNotFound
	}

	// Use pooled connection with context
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	poolConn, err := n.connPool.Get(ctx, node.Address)
	if err != nil {
		return fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	// Don't use defer - we need to handle connection errors properly
	var connErr error
	defer func() {
		if connErr != nil && isConnectionError(connErr) {
			log.Debug("[RPC] SYNC_BUCKET: Connection error to %s, clearing pool: %v", nodeID, connErr)
			poolConn.MarkUnusable()
			// Clear ALL connections to this host - they're likely all stale
			n.connPool.RemoveHost(node.Address)
		}
		poolConn.Close()
	}()

	conn := poolConn.Conn()
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	req := RPCRequest{
		Method:  "sync_bucket",
		Bucket:  bucket,
		Entries: entries,
	}
	resp, err := n.sendRPC(conn, &req)
	if err != nil {
		connErr = err
		return err
	}
	if !resp.Success {
		return errors.New(resp.Error)
	}
	return nil
}

// RPCRequest represents an inter-node RPC request.
type RPCRequest struct {
	Method    string `json:"method"`
	Key       []byte `json:"key,omitempty"`
	Value     []byte `json:"value,omitempty"`
	Timestamp int64  `json:"timestamp,omitempty"`
	Tombstone bool   `json:"tombstone,omitempty"`
	// Anti-entropy fields
	Bucket     int                    `json:"bucket,omitempty"`
	Buckets    int                    `json:"buckets,omitempty"`
	Entries    []antientropy.KeyValue `json:"entries,omitempty"`
	MerkleData []byte                 `json:"merkle_data,omitempty"`
}

// RPCResponse represents an inter-node RPC response.
type RPCResponse struct {
	Success   bool   `json:"success"`
	Value     []byte `json:"value,omitempty"`
	Timestamp int64  `json:"timestamp,omitempty"`
	Tombstone bool   `json:"tombstone,omitempty"`
	Error     string `json:"error,omitempty"`
	// Anti-entropy fields
	MerkleRoot string                 `json:"merkle_root,omitempty"`
	MerkleData []byte                 `json:"merkle_data,omitempty"`
	Entries    []antientropy.KeyValue `json:"entries,omitempty"`
}

func (n *Node) handleRPCRequest(req *RPCRequest) *RPCResponse {
	// Safety check: if node is shutting down, return error immediately
	// This prevents "store is closed" errors during graceful shutdown
	if !n.ready.Load() {
		return &RPCResponse{Success: false, Error: "node is shutting down"}
	}

	switch req.Method {
	case "get":
		// Use GetEntry to get full entry including tombstone flag
		entry, err := n.engine.GetEntry(req.Key)
		if err != nil {
			return &RPCResponse{Success: false, Error: err.Error()}
		}
		if entry == nil {
			return &RPCResponse{Success: false, Error: "key not found"}
		}
		return &RPCResponse{
			Success:   true,
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
		}

	case "put":
		var err error
		if req.Tombstone {
			log.Debug("[RPC-SERVER] Received TOMBSTONE put for key=%s (ts=%d)", string(req.Key), req.Timestamp)
			err = n.engine.DeleteWithTimestamp(req.Key, req.Timestamp)
		} else {
			err = n.engine.PutWithTimestamp(req.Key, req.Value, req.Timestamp)
		}
		if err != nil {
			return &RPCResponse{Success: false, Error: err.Error()}
		}
		return &RPCResponse{Success: true}

	case "delete":
		err := n.engine.Delete(req.Key)
		if err != nil {
			return &RPCResponse{Success: false, Error: err.Error()}
		}
		return &RPCResponse{Success: true}

	// Anti-entropy RPC methods
	case "merkle_root":
		if n.antiEntropy == nil {
			return &RPCResponse{Success: false, Error: "anti-entropy disabled"}
		}
		rootHash := n.antiEntropy.RootHash()
		return &RPCResponse{Success: true, MerkleRoot: rootHash.String()}

	case "merkle_tree":
		if n.antiEntropy == nil {
			return &RPCResponse{Success: false, Error: "anti-entropy disabled"}
		}
		tree := n.antiEntropy.LocalTree()
		data := tree.Serialize()
		return &RPCResponse{Success: true, MerkleData: data}

	case "get_bucket":
		// Get all entries in a specific bucket for synchronization
		entries := n.GetEntriesInBucket(req.Bucket, req.Buckets)
		return &RPCResponse{Success: true, Entries: entries}

	case "sync_bucket":
		// Receive entries from remote node and merge them
		for _, entry := range req.Entries {
			// Only update if remote entry is newer
			localEntry, err := n.engine.GetEntry(entry.Key)
			if err != nil || localEntry == nil || entry.Timestamp > localEntry.Timestamp {
				n.engine.PutWithTimestamp(entry.Key, entry.Value, entry.Timestamp)
			}
		}
		return &RPCResponse{Success: true}

	default:
		return &RPCResponse{Success: false, Error: "unknown method"}
	}
}

func (n *Node) rpcGet(ctx context.Context, nodeID string, key []byte) (*replication.VersionedValue, error) {
	// Get node address from ring
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		log.Warn("[RPC] GET: Node %s not found in ring", nodeID)
		return nil, ErrNodeNotFound
	}

	// Execute through circuit breaker
	breaker := n.circuitMgr.GetBreaker(nodeID)
	var result *replication.VersionedValue
	var rpcErr error

	err := breaker.Execute(ctx, func() error {
		// Try up to 2 times - first attempt might hit stale connection after node restart
		var lastErr error
		for attempt := 0; attempt < 2; attempt++ {
			var connErr error
			var attemptResult *replication.VersionedValue
			var attemptRpcErr error

			// Get pooled connection
			poolConn, err := n.connPool.Get(ctx, node.Address)
			if err != nil {
				log.Debug("[RPC] GET: Failed to get connection to %s: %v", nodeID, err)
				lastErr = fmt.Errorf("get connection to %s: %w", node.Address, err)
				continue
			}

			// Execute RPC
			func() {
				defer func() {
					if connErr != nil && isConnectionError(connErr) {
						log.Debug("[RPC] GET: Connection error to %s (attempt %d), clearing pool: %v", nodeID, attempt+1, connErr)
						poolConn.MarkUnusable()
						// Clear ALL connections to this host - they're likely all stale
						n.connPool.RemoveHost(node.Address)
					}
					poolConn.Close()
				}()

				conn := poolConn.Conn()

				// Set deadline based on context
				if deadline, ok := ctx.Deadline(); ok {
					conn.SetDeadline(deadline)
				} else {
					conn.SetDeadline(time.Now().Add(5 * time.Second))
				}

				req := RPCRequest{Method: "get", Key: key}
				resp, err := n.sendRPC(conn, &req)
				if err != nil {
					connErr = err
					log.Debug("[RPC] GET: RPC to %s failed (attempt %d): %v", nodeID, attempt+1, err)
					lastErr = fmt.Errorf("rpc to %s: %w", nodeID, err)
					return
				}

				if !resp.Success {
					// "key not found" is not an error - it's a valid response
					if resp.Error == "key not found" {
						log.Debug("[RPC] GET: Node %s returned key not found for key=%s", nodeID, string(key))
						attemptResult = nil
						lastErr = nil // Success (key not found is valid)
						return
					}
					log.Warn("[RPC] GET: Node %s returned error: %s", nodeID, resp.Error)
					attemptRpcErr = errors.New(resp.Error)
					lastErr = attemptRpcErr
					return
				}

				log.Debug("[RPC] GET: Node %s returned success for key=%s (tombstone=%v)", nodeID, string(key), resp.Tombstone)
				attemptResult = &replication.VersionedValue{
					Value:     resp.Value,
					Timestamp: resp.Timestamp,
					Tombstone: resp.Tombstone,
					Clock:     replication.NewVectorClock(),
				}
				lastErr = nil // Success
			}()

			// Check if this attempt succeeded
			if lastErr == nil {
				result = attemptResult
				rpcErr = attemptRpcErr
				return nil
			}

			// If connection error, retry; otherwise, don't retry
			if !isConnectionError(connErr) {
				rpcErr = attemptRpcErr
				return lastErr
			}
		}

		return lastErr
	})

	if err != nil {
		// Circuit breaker error or RPC error
		if err == circuitbreaker.ErrCircuitOpen {
			log.Warn("[CIRCUIT-BREAKER] GET to %s blocked: circuit open", nodeID)
		}
		if rpcErr != nil {
			return nil, rpcErr
		}
		return nil, err
	}

	return result, nil
}

func (n *Node) rpcPut(ctx context.Context, nodeID string, key []byte, value *replication.VersionedValue) error {
	// Get node address from ring
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		log.Warn("[RPC] PUT: Node %s not found in ring (ring size: %d)", nodeID, n.ring.Size())
		return ErrNodeNotFound
	}

	// Execute through circuit breaker
	breaker := n.circuitMgr.GetBreaker(nodeID)
	return breaker.Execute(ctx, func() error {
		// Try up to 2 times - first attempt might hit stale connection after node restart
		var lastErr error
		for attempt := 0; attempt < 2; attempt++ {
			var connErr error

			// Get pooled connection
			poolConn, err := n.connPool.Get(ctx, node.Address)
			if err != nil {
				lastErr = fmt.Errorf("get connection to %s: %w", node.Address, err)
				continue
			}

			// Execute RPC
			success := func() bool {
				defer func() {
					if connErr != nil && isConnectionError(connErr) {
						log.Debug("[RPC] PUT: Connection error to %s (attempt %d), clearing pool: %v", nodeID, attempt+1, connErr)
						poolConn.MarkUnusable()
						n.connPool.RemoveHost(node.Address)
					}
					poolConn.Close()
				}()

				conn := poolConn.Conn()

				// Set deadline based on context
				if deadline, ok := ctx.Deadline(); ok {
					conn.SetDeadline(deadline)
				} else {
					conn.SetDeadline(time.Now().Add(5 * time.Second))
				}

				req := RPCRequest{
					Method:    "put",
					Key:       key,
					Value:     value.Value,
					Timestamp: value.Timestamp,
					Tombstone: value.Tombstone,
				}
				if value.Tombstone {
					log.Debug("[RPC] PUT: Sending TOMBSTONE for key=%s to node %s (ts=%d)", string(key), nodeID, value.Timestamp)
				}
				resp, err := n.sendRPC(conn, &req)
				if err != nil {
					connErr = err
					log.Debug("[RPC] PUT: RPC to %s failed (attempt %d): %v", nodeID, attempt+1, err)
					lastErr = fmt.Errorf("rpc to %s: %w", nodeID, err)
					return false
				}

				if !resp.Success {
					lastErr = errors.New(resp.Error)
					return false
				}
				lastErr = nil
				return true
			}()

			if success {
				return nil
			}

			// If connection error, retry; otherwise, don't retry
			if !isConnectionError(connErr) {
				return lastErr
			}
		}

		return lastErr
	})
}

func (n *Node) rpcDelete(ctx context.Context, nodeID string, key []byte) error {
	// Get node address from ring
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return ErrNodeNotFound
	}

	// Execute through circuit breaker
	breaker := n.circuitMgr.GetBreaker(nodeID)
	return breaker.Execute(ctx, func() error {
		// Try up to 2 times - first attempt might hit stale connection after node restart
		var lastErr error
		for attempt := 0; attempt < 2; attempt++ {
			var connErr error

			// Get pooled connection
			poolConn, err := n.connPool.Get(ctx, node.Address)
			if err != nil {
				lastErr = fmt.Errorf("get connection to %s: %w", node.Address, err)
				continue
			}

			// Execute RPC
			success := func() bool {
				defer func() {
					if connErr != nil && isConnectionError(connErr) {
						log.Debug("[RPC] DELETE: Connection error to %s (attempt %d), clearing pool: %v", nodeID, attempt+1, connErr)
						poolConn.MarkUnusable()
						n.connPool.RemoveHost(node.Address)
					}
					poolConn.Close()
				}()

				conn := poolConn.Conn()

				// Set deadline based on context
				if deadline, ok := ctx.Deadline(); ok {
					conn.SetDeadline(deadline)
				} else {
					conn.SetDeadline(time.Now().Add(5 * time.Second))
				}

				req := RPCRequest{Method: "delete", Key: key}
				resp, err := n.sendRPC(conn, &req)
				if err != nil {
					connErr = err
					log.Debug("[RPC] DELETE: RPC to %s failed (attempt %d): %v", nodeID, attempt+1, err)
					lastErr = fmt.Errorf("rpc to %s: %w", nodeID, err)
					return false
				}

				if !resp.Success {
					lastErr = errors.New(resp.Error)
					return false
				}
				lastErr = nil
				return true
			}()

			if success {
				return nil
			}

			// If connection error, retry; otherwise, don't retry
			if !isConnectionError(connErr) {
				return lastErr
			}
		}

		return lastErr
	})
}

// getConnection is deprecated - we now create connections per request
// Keeping for potential future connection pooling
func (n *Node) getConnection(nodeID string) (net.Conn, error) {
	// Get node address from ring
	node := n.ring.GetNodeByID(nodeID)
	if node == nil {
		return nil, ErrNodeNotFound
	}

	// Create new connection
	conn, err := net.DialTimeout("tcp", node.Address, 5*time.Second)
	if err != nil {
		return nil, err
	}

	return conn, nil
}

func (n *Node) sendRPC(conn net.Conn, req *RPCRequest) (*RPCResponse, error) {
	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)

	if err := encoder.Encode(req); err != nil {
		return nil, err
	}

	var resp RPCResponse
	if err := decoder.Decode(&resp); err != nil {
		return nil, err
	}

	return &resp, nil
}

// isConnectionError checks if an error indicates a broken connection.
// These errors mean the connection should not be returned to the pool.
func isConnectionError(err error) bool {
	if err == nil {
		return false
	}

	// Check for EOF (connection closed by peer)
	if err == io.EOF {
		return true
	}

	// Check for common network errors
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	// Check for wrapped errors containing connection-related strings
	errStr := err.Error()
	connectionErrors := []string{
		"connection reset",
		"connection refused",
		"broken pipe",
		"EOF",
		"use of closed network connection",
		"connection timed out",
		"no route to host",
		"network is unreachable",
	}
	for _, ce := range connectionErrors {
		if contains(errStr, ce) {
			return true
		}
	}

	return false
}

// contains checks if s contains substr (case-insensitive for error matching).
func contains(s, substr string) bool {
	return len(s) >= len(substr) &&
		(s == substr ||
			len(s) > len(substr) &&
				(strings.Contains(strings.ToLower(s), strings.ToLower(substr))))
}

// Stats returns node statistics.
type NodeStats struct {
	ID                  string
	Ready               bool
	RingSize            int
	AliveMembers        int
	StorageStats        storage.EngineStats
	CoordinatorStats    replication.CoordinatorStats
	CircuitBreakerStats *circuitbreaker.ManagerStats
	HintStats           *hintedhandoff.HintStoreStats
	Metrics             NodeMetricsSnapshot
}

// NodeMetricsSnapshot represents a snapshot of node operation metrics.
type NodeMetricsSnapshot struct {
	GetsTotal      int64
	PutsTotal      int64
	DeletesTotal   int64
	ReplicatedPuts int64
	HintsStored    int64
	HintsDelivered int64
}

func (n *Node) Stats() NodeStats {
	stats := NodeStats{
		ID:               n.id,
		Ready:            n.ready.Load(),
		RingSize:         n.ring.Size(),
		AliveMembers:     len(n.gossip.AliveMembers()),
		StorageStats:     n.engine.Stats(),
		CoordinatorStats: n.coordinator.Stats(),
		Metrics: NodeMetricsSnapshot{
			GetsTotal:      n.metrics.GetsTotal.Load(),
			PutsTotal:      n.metrics.PutsTotal.Load(),
			DeletesTotal:   n.metrics.DeletesTotal.Load(),
			ReplicatedPuts: n.metrics.ReplicatedPuts.Load(),
			HintsStored:    n.metrics.HintsStored.Load(),
			HintsDelivered: n.metrics.HintsDelivered.Load(),
		},
	}

	// Add circuit breaker stats
	if n.circuitMgr != nil {
		cbStats := n.circuitMgr.Stats()
		stats.CircuitBreakerStats = &cbStats
	}

	if n.hintStore != nil {
		hintStats := n.hintStore.Stats()
		stats.HintStats = &hintStats
	}

	return stats
}

// ID returns the node ID.
func (n *Node) ID() string {
	return n.id
}

// ResetAllCircuitBreakers resets all circuit breakers to closed state.
// This is useful for testing or when nodes are known to have recovered.
func (n *Node) ResetAllCircuitBreakers() {
	if n.circuitMgr != nil {
		n.circuitMgr.Reset()
		log.Debug("[CIRCUIT-BREAKER] Reset all circuit breakers on node %s", n.id)
	}
}

// Range performs a local range query.
func (n *Node) Range(start, end []byte, limit int) (*storage.ScanResult, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	return n.engine.Scan(storage.RangeOptions{
		Start: start,
		End:   end,
		Limit: limit,
	})
}

// Prefix performs a local prefix query.
func (n *Node) Prefix(prefix []byte, limit int) (*storage.ScanResult, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	return n.engine.PrefixScan(storage.PrefixOptions{
		Prefix: prefix,
		Limit:  limit,
	})
}

// Keys returns all keys in a range (without values, for efficiency).
func (n *Node) Keys(start, end []byte, limit int) ([][]byte, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	result, err := n.engine.Scan(storage.RangeOptions{
		Start: start,
		End:   end,
		Limit: limit,
	})
	if err != nil {
		return nil, err
	}

	keys := make([][]byte, len(result.Entries))
	for i, entry := range result.Entries {
		keys[i] = entry.Key
	}
	return keys, nil
}

// IsReady returns whether the node is ready.
func (n *Node) IsReady() bool {
	return n.ready.Load()
}

// GetRingNodes returns all nodes in the hash ring.
func (n *Node) GetRingNodes() []*consistenthash.Node {
	return n.ring.GetAllNodes()
}

// TriggerAntiEntropy manually triggers anti-entropy synchronization.
func (n *Node) TriggerAntiEntropy() {
	if n.antiEntropy == nil {
		log.Warn("[ANTI-ENTROPY] Cannot trigger - anti-entropy is disabled")
		return
	}
	n.runAntiEntropy()
}

// AntiEntropyStatsResponse holds anti-entropy statistics.
type AntiEntropyStatsResponse struct {
	Enabled        bool                                   `json:"enabled"`
	Runs           int64                                  `json:"runs"`
	MerkleRootHash string                                 `json:"merkle_root_hash"`
	MerkleBuckets  int                                    `json:"merkle_buckets"`
	MerkleLevels   int                                    `json:"merkle_levels"`
	NonEmptyLeaves int                                    `json:"non_empty_leaves"`
	TotalNodes     int                                    `json:"total_nodes"`
	RateLimiter    *ratelimit.AntiEntropyRateLimiterStats `json:"rate_limiter,omitempty"`
}

// AntiEntropyStats returns anti-entropy statistics.
func (n *Node) AntiEntropyStats() *AntiEntropyStatsResponse {
	if n.antiEntropy == nil {
		return nil
	}

	treeStats := n.antiEntropy.LocalTree().Stats()

	resp := &AntiEntropyStatsResponse{
		Enabled:        true,
		Runs:           n.metrics.AntiEntropyRuns.Load(),
		MerkleRootHash: treeStats.RootHash,
		MerkleBuckets:  treeStats.Buckets,
		MerkleLevels:   treeStats.Levels,
		NonEmptyLeaves: treeStats.NonEmptyLeaves,
		TotalNodes:     treeStats.TotalNodes,
	}

	if n.aeRateLimiter != nil {
		rlStats := n.aeRateLimiter.Stats()
		resp.RateLimiter = &rlStats
	}

	return resp
}

// SetAntiEntropyRateLimits updates anti-entropy rate limiting configuration.
func (n *Node) SetAntiEntropyRateLimits(cfg ratelimit.AntiEntropyRateLimiterConfig) {
	if n.aeRateLimiter != nil {
		n.aeRateLimiter.UpdateConfig(cfg)
		log.Debug("[ANTI-ENTROPY] Rate limiter updated: enabled=%v, buckets/s=%.1f, entries/s=%.1f, bytes/s=%d",
			cfg.Enabled, cfg.BucketsPerSecond, cfg.EntriesPerSecond, cfg.BytesPerSecond)
	}
}

// GetAntiEntropyRateLimiter returns the anti-entropy rate limiter (for API handlers).
func (n *Node) GetAntiEntropyRateLimiter() *ratelimit.AntiEntropyRateLimiter {
	return n.aeRateLimiter
}

// Backup creates a backup of the node's data.
func (n *Node) Backup(outputPath string, compress bool) (*backup.BackupStats, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	// Create backup directory if needed
	backupDir := filepath.Dir(outputPath)
	if err := ensureDir(backupDir); err != nil {
		return nil, fmt.Errorf("create backup dir: %w", err)
	}

	// Create adapter for storage engine
	source := &engineDataSource{engine: n.engine}

	opts := backup.BackupOptions{
		OutputPath:     outputPath,
		Compression:    compress,
		IncludeExpired: false,
	}

	log.Info("[BACKUP] Starting backup to %s (compression=%v)", outputPath, compress)
	stats, err := n.backupMgr.Backup(source, opts)
	if err != nil {
		log.Error("[BACKUP] Failed: %v", err)
		return nil, err
	}

	log.Info("[BACKUP] Completed: %d entries, %d bytes, %v",
		stats.EntryCount, stats.BytesWritten, stats.Duration)
	return stats, nil
}

// Restore restores data from a backup file.
func (n *Node) Restore(inputPath string, dryRun bool) (*backup.RestoreStats, error) {
	if !n.ready.Load() {
		return nil, ErrNodeNotReady
	}

	// Create adapter for storage engine
	sink := &engineDataSink{engine: n.engine}

	opts := backup.RestoreOptions{
		InputPath: inputPath,
		DryRun:    dryRun,
	}

	log.Info("[RESTORE] Starting restore from %s (dryRun=%v)", inputPath, dryRun)
	stats, err := n.backupMgr.Restore(sink, opts)
	if err != nil {
		log.Error("[RESTORE] Failed: %v", err)
		return nil, err
	}

	log.Info("[RESTORE] Completed: %d entries added, %d skipped, %v",
		stats.EntriesAdded, stats.EntriesSkipped, stats.Duration)
	return stats, nil
}

// ListBackups returns available backups in a directory.
func (n *Node) ListBackups(dir string) ([]backup.BackupInfo, error) {
	if dir == "" {
		dir = filepath.Join(n.config.DataDir, "backups")
	}
	return n.backupMgr.ListBackups(dir)
}

// ValidateBackup validates a backup file.
func (n *Node) ValidateBackup(path string) (*backup.ValidationResult, error) {
	return n.backupMgr.ValidateBackup(path)
}

// BackupProgress returns the current backup/restore progress.
func (n *Node) BackupProgress() *backup.BackupProgress {
	return n.backupMgr.Progress()
}

// engineDataSource adapts storage.Engine to backup.StreamingDataSource.
type engineDataSource struct {
	engine *storage.Engine
}

// AllEntries returns all entries (legacy batch method).
// DEPRECATED: Use StreamAllEntries for large datasets.
func (s *engineDataSource) AllEntries() ([]*backup.Entry, error) {
	entries, err := s.engine.AllEntries()
	if err != nil {
		return nil, err
	}

	result := make([]*backup.Entry, len(entries))
	for i, e := range entries {
		result[i] = &backup.Entry{
			Key:       e.Key,
			Value:     e.Value,
			Timestamp: e.Timestamp,
			Tombstone: e.Tombstone,
			TTL:       e.TTL,
		}
	}
	return result, nil
}

// StreamAllEntries streams all entries without loading into memory.
func (s *engineDataSource) StreamAllEntries(callback func(*backup.Entry) error) error {
	return s.engine.StreamAllEntries(func(e *storage.Entry) error {
		return callback(&backup.Entry{
			Key:       e.Key,
			Value:     e.Value,
			Timestamp: e.Timestamp,
			Tombstone: e.Tombstone,
			TTL:       e.TTL,
		})
	})
}

// engineDataSink adapts storage.Engine to backup.DataSink.
type engineDataSink struct {
	engine *storage.Engine
}

func (s *engineDataSink) PutWithTimestamp(key, value []byte, timestamp int64) error {
	return s.engine.PutWithTimestamp(key, value, timestamp)
}

// ensureDir ensures a directory exists.
func ensureDir(dir string) error {
	return mkdir(dir, 0755)
}

// mkdir wraps os.MkdirAll for testability.
var mkdir = func(path string, perm os.FileMode) error {
	return os.MkdirAll(path, perm)
}
