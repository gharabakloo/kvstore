# Quorum-Based Replication

This document describes the quorum-based replication system used for distributed reads and writes in the kvstore system.

## Overview

Quorum replication ensures data consistency across distributed nodes by requiring a minimum number of replicas to acknowledge operations. The system uses configurable N/R/W parameters and vector clocks for conflict detection.

**Location:** `pkg/replication/coordinator.go`

## Key Concepts

### N/R/W Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| N (Replication Factor) | Total copies of each key | 3 |
| W (Write Quorum) | Writes required for success | 2 |
| R (Read Quorum) | Reads required for success | 2 |

### Consistency Guarantee

**Strong Consistency:** When `W + R > N`, every read sees the most recent write:

```
N=3, W=2, R=2: W+R=4 > 3 ✓ Strong consistency

Write succeeds on nodes: [A, B]
Read queries nodes:      [B, C]
Overlap:                 [B] ← At least one node has latest value
```

**Eventual Consistency:** When `W + R ≤ N`, reads may return stale data:

```
N=3, W=1, R=1: W+R=2 ≤ 3 ✗ Eventual consistency

Write succeeds on:  [A]
Read queries:       [C] ← May miss the write
```

## Implementation

### Coordinator Structure

```go
// pkg/replication/coordinator.go:278-295
type Coordinator struct {
    config       ReplicationConfig
    client       ReplicaClient
    nodeSelector NodeSelector
    localNodeID  string

    // Metrics
    readOps       atomic.Int64
    writeOps      atomic.Int64
    readRepairs   atomic.Int64
    sloppyWrites  atomic.Int64
}

type ReplicationConfig struct {
    ReplicationFactor int           // N
    WriteQuorum       int           // W
    ReadQuorum        int           // R
    WriteTimeout      time.Duration
    ReadTimeout       time.Duration
    SloppyQuorum      bool          // Allow sloppy quorum
    ReadRepair        bool          // Enable read repair
    ReadRepairChance  float64       // Probability of repair (0.0-1.0)
}
```

### Write Path

```go
// pkg/replication/coordinator.go:478-597
func (c *Coordinator) Write(ctx context.Context, key, value []byte) error {
    // 1. Read current version (optional, for vector clock)
    currentValue, _ := c.Read(ctx, key)

    // 2. Create new versioned value
    newValue := &VersionedValue{
        Value:     value,
        Clock:     NewVectorClock(),
        Timestamp: time.Now().UnixNano(),
    }
    if currentValue != nil && currentValue.Clock != nil {
        newValue.Clock = currentValue.Clock.Clone()
    }
    newValue.Clock.Increment(c.localNodeID)

    // 3. Write to replicas
    return c.writeToReplicas(ctx, key, newValue)
}

func (c *Coordinator) writeToReplicas(ctx context.Context, key []byte, value *VersionedValue) error {
    nodes := c.nodeSelector.SelectNodes(key, c.config.ReplicationFactor)
    quorum := c.config.WriteQuorum

    // Send writes in parallel
    responseCh := make(chan ReplicaResponse, len(nodes))
    for _, nodeID := range nodes {
        go func(id string) {
            err := c.client.Put(ctx, id, key, value)
            responseCh <- ReplicaResponse{NodeID: id, Success: err == nil, Error: err}
        }(nodeID)
    }

    // Collect responses until quorum
    successCount := 0
    unavailable := make(map[string]bool)

    for i := 0; i < len(nodes); i++ {
        resp := <-responseCh
        if resp.Success {
            successCount++
            if successCount >= quorum {
                // Quorum met - handle sloppy quorum for failures
                if c.config.SloppyQuorum && len(unavailable) > 0 {
                    go c.doSloppyWrite(ctx, key, value, unavailable)
                }
                return nil
            }
        } else {
            unavailable[resp.NodeID] = true
        }
    }

    return fmt.Errorf("quorum not met: got %d, need %d", successCount, quorum)
}
```

### Read Path

```go
// pkg/replication/coordinator.go:316-426
func (c *Coordinator) Read(ctx context.Context, key []byte) (*VersionedValue, error) {
    nodes := c.nodeSelector.SelectNodes(key, c.config.ReplicationFactor)
    quorum := c.config.ReadQuorum

    // Send reads in parallel
    responseCh := make(chan ReplicaResponse, len(nodes))
    for _, nodeID := range nodes {
        go func(id string) {
            value, err := c.client.Get(ctx, id, key)
            responseCh <- ReplicaResponse{
                NodeID:  id,
                Value:   value,
                Success: err == nil,
                Error:   err,
            }
        }(nodeID)
    }

    // Collect responses
    var responses []ReplicaResponse
    successCount := 0

    for i := 0; i < len(nodes); i++ {
        resp := <-responseCh
        responses = append(responses, resp)
        if resp.Success {
            successCount++
            if successCount >= quorum {
                // Quorum met - resolve conflicts
                latest, _ := c.resolveReadConflict(responses)

                // Trigger read repair in background
                go c.detectAndRepairStaleReplicas(key, latest, responses)

                return latest, nil
            }
        }
    }

    return nil, fmt.Errorf("quorum not met: got %d, need %d", successCount, quorum)
}
```

## Vector Clocks

Vector clocks track causality between operations across nodes.

### Structure

```go
// pkg/replication/coordinator.go:80-98
type VectorClock struct {
    Entries map[string]uint64 `json:"entries"` // nodeID → counter
    mu      sync.RWMutex
}

func NewVectorClock() *VectorClock {
    return &VectorClock{Entries: make(map[string]uint64)}
}

func (vc *VectorClock) Increment(nodeID string) {
    vc.mu.Lock()
    defer vc.mu.Unlock()
    vc.Entries[nodeID]++
}
```

### Comparison

```go
// pkg/replication/coordinator.go:142-176
type VectorClockComparison int

const (
    VCBefore     VectorClockComparison = -1 // vc happened before other
    VCEqual      VectorClockComparison = 0  // equal
    VCAfter      VectorClockComparison = 1  // vc happened after other
    VCConcurrent VectorClockComparison = 2  // concurrent (conflict!)
)

func (vc *VectorClock) Compare(other *VectorClock) VectorClockComparison {
    less := false
    greater := false

    for node, count := range vc.Entries {
        if count < other.Entries[node] {
            less = true
        } else if count > other.Entries[node] {
            greater = true
        }
    }

    for node, count := range other.Entries {
        if _, ok := vc.Entries[node]; !ok && count > 0 {
            less = true
        }
    }

    if less && greater {
        return VCConcurrent // Conflict!
    } else if less {
        return VCBefore
    } else if greater {
        return VCAfter
    }
    return VCEqual
}
```

### Conflict Resolution

```go
// pkg/replication/coordinator.go:428-476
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

        cmp := latest.Clock.Compare(resp.Value.Clock)
        switch cmp {
        case VCBefore:
            latest = resp.Value
        case VCAfter:
            // Keep latest
        case VCConcurrent:
            conflicts = append(conflicts, resp.Value)
        }
    }

    // Resolve conflicts with last-write-wins
    if len(conflicts) > 0 {
        for _, conflict := range conflicts {
            if conflict.Timestamp > latest.Timestamp {
                latest = conflict
            }
        }
    }

    return latest, nil
}
```

## Read Repair

Read repair fixes stale replicas discovered during reads:

```go
// pkg/replication/coordinator.go:650-688
func (c *Coordinator) detectAndRepairStaleReplicas(key []byte, latest *VersionedValue, responses []ReplicaResponse) {
    var staleNodes []string

    for _, resp := range responses {
        if !resp.Success {
            continue
        }
        if c.isStale(resp.Value, latest) {
            staleNodes = append(staleNodes, resp.NodeID)
        }
    }

    if len(staleNodes) > 0 && c.config.ReadRepair {
        // Apply probability
        if rand.Float64() <= c.config.ReadRepairChance {
            c.ReadRepair(context.Background(), key, latest, staleNodes)
        }
    }
}

func (c *Coordinator) ReadRepair(ctx context.Context, key []byte, latest *VersionedValue, staleNodes []string) {
    for _, nodeID := range staleNodes {
        if err := c.client.Put(ctx, nodeID, key, latest); err != nil {
            log.Warn("[READ-REPAIR] Failed to repair %s: %v", nodeID, err)
        }
    }
}
```

## Sloppy Quorum

When primary replicas are unavailable, sloppy quorum writes to alternate nodes:

```go
// pkg/replication/coordinator.go:599-623
func (c *Coordinator) doSloppyWrite(ctx context.Context, key []byte, value *VersionedValue, unavailable map[string]bool) {
    // Find alternate nodes
    alternates := c.nodeSelector.SelectNodesExcluding(key, len(unavailable), unavailable)

    for _, nodeID := range alternates {
        if err := c.client.Put(ctx, nodeID, key, value); err != nil {
            log.Warn("[REPLICATION] Sloppy write to %s failed: %v", nodeID, err)
        } else {
            log.Debug("[REPLICATION] Sloppy write to %s succeeded", nodeID)
        }
    }
}
```

**Note:** Sloppy quorum writes are stored as hints and delivered when the original node recovers (see [Hinted Handoff](hinted-handoff.md)).

## Consistency Levels

```go
// pkg/replication/coordinator.go:45-52
type ConsistencyLevel int

const (
    LevelOne    ConsistencyLevel = iota // Single replica
    LevelQuorum                         // Majority
    LevelAll                            // All replicas
)
```

### Quorum Calculator

```go
// pkg/replication/coordinator.go:832-894
type QuorumCalculator struct {
    N int
}

func (qc *QuorumCalculator) StrongConsistency() (w, r int) {
    w = (qc.N + 1) / 2
    r = (qc.N + 1) / 2
    if w+r <= qc.N {
        w++
    }
    return
}

func (qc *QuorumCalculator) HighAvailabilityWrite() (w, r int) {
    return 1, qc.N
}

func (qc *QuorumCalculator) HighAvailabilityRead() (w, r int) {
    return qc.N, 1
}

func (qc *QuorumCalculator) EventualConsistency() (w, r int) {
    return 1, 1
}
```

## Configuration Profiles

| Profile | N | W | R | Guarantee |
|---------|---|---|---|-----------|
| Balanced | 3 | 2 | 2 | Strong consistency |
| High-Throughput | 3 | 1 | 1 | Eventual consistency |
| Strong-Consistency | 3 | 3 | 1 | All writes acknowledged |
| High-Availability | 5 | 2 | 2 | Tolerates 2 failures |

## Delete Operations

Deletes are implemented as tombstone writes:

```go
// pkg/replication/coordinator.go:625-648
func (c *Coordinator) Delete(ctx context.Context, key []byte) error {
    currentValue, _ := c.Read(ctx, key)

    clock := NewVectorClock()
    if currentValue != nil && currentValue.Clock != nil {
        clock = currentValue.Clock.Clone()
    }
    clock.Increment(c.localNodeID)

    tombstone := &VersionedValue{
        Clock:     clock,
        Timestamp: time.Now().UnixNano(),
        Tombstone: true,
    }

    return c.writeToReplicas(ctx, key, tombstone)
}
```

## Metrics

```go
// pkg/replication/coordinator.go:785-829
type CoordinatorStats struct {
    ReadOps           int64
    WriteOps          int64
    AvgReadLatencyUs  float64
    AvgWriteLatencyUs float64
    ReadRepairs       int64
    RepairedNodes     int64
    RepairFailures    int64
    RepairSuccessRate float64
}
```

## Related Documentation

- [Consistent Hashing](consistent-hashing.md) - Replica node selection
- [Hinted Handoff](hinted-handoff.md) - Sloppy quorum hint storage
- [Merkle Trees](merkle-trees.md) - Anti-entropy synchronization
- [Vector Clocks](quorum-replication.md#vector-clocks) - Conflict detection

## References

- DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007
- Vogels, "Eventually Consistent", ACM Queue, 2008
- Lamport, "Time, Clocks, and the Ordering of Events in a Distributed System", 1978
