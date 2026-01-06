# Consistent Hashing

This document describes the consistent hashing implementation used for data partitioning in the kvstore distributed system.

## Overview

Consistent hashing is a technique for distributing data across multiple nodes in a way that minimizes data movement when nodes join or leave the cluster. Unlike traditional hashing (where adding a node requires rehashing all keys), consistent hashing only requires rehashing a fraction of keys.

**Location:** `pkg/consistenthash/ring.go`

## Key Concepts

### Hash Ring

Keys and nodes are mapped to positions on a circular hash space (0 to 2^64-1):

```
                    0
                    │
            ┌───────┴───────┐
            │               │
       N1 ──┤               ├── N2
            │    Hash       │
            │    Ring       │
       N3 ──┤               ├── K1
            │               │
            └───────┬───────┘
                    │
                  2^64
```

Keys are assigned to the first node encountered when walking clockwise from the key's hash position.

### Virtual Nodes

To ensure even distribution, each physical node is represented by multiple **virtual nodes** on the ring:

```
Physical Node A → Virtual nodes: A-0, A-1, A-2, ... A-149
Physical Node B → Virtual nodes: B-0, B-1, B-2, ... B-149
```

**Benefits:**
- Even load distribution (nodes with similar capacity get similar load)
- Smoother rebalancing when nodes join/leave
- Handles heterogeneous nodes (more virtual nodes = more load)

**Default:** 150 virtual nodes per physical node

## Implementation

### Ring Structure

```go
// pkg/consistenthash/ring.go:15-25
type Ring struct {
    mu           sync.RWMutex
    hashFunc     HashFunc              // SHA256-based hashing
    virtualNodes int                   // Virtual nodes per physical node
    nodes        map[string]*Node      // Physical node registry
    ring         []VirtualNode         // Sorted virtual node positions
    nodeRing     map[string][]uint64   // Hash positions by node ID
}

type VirtualNode struct {
    Hash   uint64
    NodeID string
}

type Node struct {
    ID       string
    Address  string
    Metadata map[string]string
}
```

### Hash Function

Uses SHA256 for uniform distribution:

```go
// pkg/consistenthash/ring.go:45-52
func (r *Ring) hash(key string) uint64 {
    h := sha256.Sum256([]byte(key))
    // Use first 8 bytes as uint64
    return binary.BigEndian.Uint64(h[:8])
}
```

### Adding a Node

```go
// pkg/consistenthash/ring.go:60-95
func (r *Ring) AddNode(node *Node) {
    r.mu.Lock()
    defer r.mu.Unlock()

    r.nodes[node.ID] = node
    positions := make([]uint64, 0, r.virtualNodes)

    // Create virtual nodes
    for i := 0; i < r.virtualNodes; i++ {
        virtualKey := fmt.Sprintf("%s-%d", node.ID, i)
        hash := r.hash(virtualKey)

        r.ring = append(r.ring, VirtualNode{
            Hash:   hash,
            NodeID: node.ID,
        })
        positions = append(positions, hash)
    }

    r.nodeRing[node.ID] = positions

    // Keep ring sorted for binary search
    sort.Slice(r.ring, func(i, j int) bool {
        return r.ring[i].Hash < r.ring[j].Hash
    })
}
```

### Finding Responsible Nodes

```go
// pkg/consistenthash/ring.go:120-160
func (r *Ring) GetNodes(key []byte, count int) []string {
    r.mu.RLock()
    defer r.mu.RUnlock()

    if len(r.ring) == 0 {
        return nil
    }

    hash := r.hash(string(key))

    // Binary search for first position >= hash
    idx := sort.Search(len(r.ring), func(i int) bool {
        return r.ring[i].Hash >= hash
    })

    // Wrap around if at end
    if idx == len(r.ring) {
        idx = 0
    }

    // Collect unique nodes
    seen := make(map[string]bool)
    var nodes []string

    for i := 0; len(nodes) < count && i < len(r.ring); i++ {
        pos := (idx + i) % len(r.ring)
        nodeID := r.ring[pos].NodeID

        if !seen[nodeID] {
            seen[nodeID] = true
            nodes = append(nodes, nodeID)
        }
    }

    return nodes
}
```

## Key Operations

### Lookup Complexity

| Operation | Complexity | Description |
|-----------|------------|-------------|
| `AddNode` | O(v log n) | Insert v virtual nodes, re-sort ring |
| `RemoveNode` | O(v log n) | Remove v virtual nodes, re-sort ring |
| `GetNodes` | O(log n) | Binary search + linear scan for replicas |
| `GetNodeByID` | O(1) | Direct map lookup |

Where:
- `v` = virtual nodes per physical node (default 150)
- `n` = total virtual nodes in ring

### Configuration

```go
// Default configuration
const DefaultVirtualNodes = 150

func NewRing(virtualNodes int) *Ring {
    if virtualNodes <= 0 {
        virtualNodes = DefaultVirtualNodes
    }
    return &Ring{
        hashFunc:     sha256Hash,
        virtualNodes: virtualNodes,
        nodes:        make(map[string]*Node),
        ring:         make([]VirtualNode, 0),
        nodeRing:     make(map[string][]uint64),
    }
}
```

## Replication

The ring is used to determine replica placement:

```go
// Get N replica nodes for a key
func (r *Ring) GetNodes(key []byte, n int) []string {
    // Returns n distinct physical nodes responsible for key
    // Used by replication coordinator for quorum operations
}
```

**Example with N=3:**
```
Key "user:123" hashes to position 42000
Ring positions: [10000:A, 25000:B, 30000:A, 45000:C, 60000:B, 80000:C]

Walking clockwise from 42000:
1. First node: C (at 45000)
2. Second node: B (at 60000)
3. Third node: A (at 10000, wrapped around)

Result: ["C", "B", "A"]
```

## Node Metadata

Nodes can store arbitrary metadata for service discovery:

```go
node := &Node{
    ID:      "node-1",
    Address: "192.168.1.10:7000",
    Metadata: map[string]string{
        "rpc_addr": "192.168.1.10:7001",
        "zone":     "us-east-1a",
        "rack":     "rack-3",
    },
}
ring.AddNode(node)
```

**Common metadata:**
- `rpc_addr`: RPC server address for inter-node communication
- `zone`: Availability zone for rack-aware placement
- `weight`: Custom weight for heterogeneous clusters

## Load Distribution

### Theoretical Distribution

With v virtual nodes per physical node:
- Expected load per node: `1/n` (where n = physical nodes)
- Standard deviation: `σ ≈ √(1/v)`

### Virtual Node Tuning

| Virtual Nodes | Load Imbalance | Memory per Node |
|---------------|----------------|-----------------|
| 50 | ~14% | ~800 bytes |
| 150 (default) | ~8% | ~2.4 KB |
| 500 | ~4% | ~8 KB |

**Trade-offs:**
- More virtual nodes = better distribution, more memory
- Fewer virtual nodes = worse distribution, less memory
- 150 provides good balance for most use cases

## Ring Stability

### Node Joins

When a new node joins:
1. Virtual nodes are inserted into the ring
2. Only keys in the new node's ranges are affected
3. Affected keys are approximately `k/n` (where k=total keys, n=nodes after join)

### Node Departures

When a node leaves:
1. Virtual nodes are removed from the ring
2. Keys are redistributed to successor nodes
3. Affected keys are approximately `k/n` (where n=nodes after departure)

### Compared to Modulo Hashing

| Scenario | Consistent Hashing | Modulo Hashing |
|----------|-------------------|----------------|
| Add 1 node (5→6) | ~17% keys move | ~83% keys move |
| Remove 1 node (5→4) | ~20% keys move | ~80% keys move |
| Scale 10→100 nodes | Gradual migration | Complete rehash |

## Usage in kvstore

### Key Assignment

```go
// In replication coordinator
func (c *Coordinator) getReplicaNodes(key []byte) []string {
    return c.ring.GetNodes(key, c.config.ReplicationFactor)
}
```

### Partition Ownership

```go
// Check if this node owns a key
func (n *Node) isLocalReplica(key []byte) bool {
    owners := n.ring.GetNodes(key, n.config.ReplicationFactor)
    for _, owner := range owners {
        if owner == n.id {
            return true
        }
    }
    return false
}
```

### Anti-Entropy Ranges

```go
// Get key range for a node's partition
func (r *Ring) GetNodeRange(nodeID string) (start, end uint64) {
    positions := r.nodeRing[nodeID]
    // Each virtual node handles keys from predecessor to itself
    // ...
}
```

## Related Documentation

- [Quorum Replication](quorum-replication.md) - Uses ring for replica placement
- [Gossip Protocol](gossip-protocol.md) - Propagates ring membership changes
- [Hinted Handoff](hinted-handoff.md) - Uses ring to find hint destinations

## References

- Karger et al., "Consistent Hashing and Random Trees", STOC 1997
- DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007
