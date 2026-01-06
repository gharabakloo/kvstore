# Hinted Handoff

This document describes the hinted handoff mechanism used to handle temporary node failures in the kvstore distributed system.

## Overview

Hinted handoff is a technique for maintaining write availability when replica nodes are temporarily unavailable. When a write cannot reach its intended destination, the write is stored as a "hint" on an available node and delivered later when the target node recovers.

**Location:** `pkg/hintedhandoff/hintedhandoff.go`

## How It Works

```
Normal Write:
  Client → Node A → Replicas [B, C, D]
                      ↓
                    Success

Write with Node C down:
  Client → Node A → Replicas [B, D] + Hint for C stored on E
                      ↓
                    Success (W quorum met)
                      ↓
  Later: Node C recovers → E delivers hint → C has data
```

## Components

### Hint Structure

```go
// pkg/hintedhandoff/hintedhandoff.go:29-40
type Hint struct {
    ID           uint64 `json:"id"`
    TargetNodeID string `json:"target_node_id"` // Intended destination
    Key          []byte `json:"key"`
    Value        []byte `json:"value"`
    Timestamp    int64  `json:"timestamp"`
    TTL          int64  `json:"ttl,omitempty"`
    CreatedAt    int64  `json:"created_at"`
    Attempts     int    `json:"attempts"`        // Delivery attempts
    LastAttempt  int64  `json:"last_attempt"`
}
```

### Hint Store

```go
// pkg/hintedhandoff/hintedhandoff.go:52-73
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

    // Persistence
    dirty     atomic.Bool
    persistCh chan struct{}
    closeCh   chan struct{}
}
```

### Configuration

```go
// pkg/hintedhandoff/hintedhandoff.go:84-93
func DefaultHintStoreConfig(dir string) HintStoreConfig {
    return HintStoreConfig{
        Dir:             dir,
        MaxHintsPerNode: 10000,          // Max hints per failed node
        Retention:       72 * time.Hour, // 3 days
        PersistInterval: 30 * time.Second,
        DebounceMs:      500,            // Batch writes
    }
}
```

## Storing Hints

```go
// pkg/hintedhandoff/hintedhandoff.go:129-164
func (hs *HintStore) Store(targetNodeID string, key, value []byte, timestamp int64, ttl time.Duration) error {
    if hs.closed.Load() {
        return ErrHintStoreClosed
    }

    hs.mu.Lock()
    defer hs.mu.Unlock()

    // Check max hints limit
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

    // Mark dirty for persistence
    hs.markDirty()

    return nil
}
```

## Hint Delivery

### Hinted Handoff Manager

```go
// pkg/hintedhandoff/hintedhandoff.go:561-596
type HintedHandoff struct {
    store        *HintStore
    deliveryFunc DeliveryFunc
    isNodeAlive  NodeAvailabilityChecker
    interval     time.Duration
    maxAttempts  int

    running atomic.Bool
    closeCh chan struct{}
}

type DeliveryFunc func(targetNodeID string, hint *Hint) error
type NodeAvailabilityChecker func(nodeID string) bool
```

### Delivery Loop

```go
// pkg/hintedhandoff/hintedhandoff.go:636-687
func (hh *HintedHandoff) deliverHints() {
    nodesWithHints := hh.store.GetNodesWithHints()
    if len(nodesWithHints) == 0 {
        return
    }

    for _, nodeID := range nodesWithHints {
        // Only attempt if node is alive
        if hh.isNodeAlive != nil && !hh.isNodeAlive(nodeID) {
            continue
        }

        hints := hh.store.GetHintsForNode(nodeID)
        delivered := 0

        for _, hint := range hints {
            // Skip if max attempts reached
            if hint.Attempts >= hh.maxAttempts {
                hh.store.Remove(hint.ID)
                continue
            }

            // Attempt delivery
            err := hh.deliveryFunc(nodeID, hint)
            if err == nil {
                hh.store.Remove(hint.ID)
                delivered++
            } else {
                hh.store.MarkAttempt(hint.ID)
                break // Stop trying this node
            }
        }
    }
}
```

### On Node Recovery

```go
// pkg/hintedhandoff/hintedhandoff.go:691-719
func (hh *HintedHandoff) DeliverToNode(nodeID string) (delivered, failed int) {
    hints := hh.store.GetHintsForNode(nodeID)
    if len(hints) == 0 {
        return 0, 0
    }

    log.Info("[HINTED-HANDOFF] Node %s recovered, delivering %d hints", nodeID, len(hints))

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

    return delivered, failed
}
```

## Persistence

### File Format

```
┌─────────────────────────────────────────────┐
│              Header (16 bytes)               │
├─────────────────────────────────────────────┤
│ NextID (8 bytes) │ Count (8 bytes)          │
├─────────────────────────────────────────────┤
│              Hints (variable)                │
│  ┌─────────────────────────────────────────┐│
│  │ Length (4) │ JSON-encoded Hint          ││
│  └─────────────────────────────────────────┘│
│  ┌─────────────────────────────────────────┐│
│  │ Length (4) │ JSON-encoded Hint          ││
│  └─────────────────────────────────────────┘│
│                    ...                       │
└─────────────────────────────────────────────┘
```

### Persist with Debouncing

```go
// pkg/hintedhandoff/hintedhandoff.go:471-495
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

    hs.dirty.Store(false)
    hs.lastPersist.Store(nowMs)

    if err := hs.persist(); err != nil {
        log.Error("[HINTED-HANDOFF] Persist error: %v", err)
        hs.dirty.Store(true) // Retry
        return false
    }

    return true
}
```

### Atomic File Write

```go
// pkg/hintedhandoff/hintedhandoff.go:347-402
func (hs *HintStore) persist() error {
    // Write to temp file first
    path := filepath.Join(hs.dir, "hints.dat")
    tmpPath := path + ".tmp"

    file, err := os.Create(tmpPath)
    if err != nil {
        return err
    }

    // Write header + hints
    // ...

    file.Sync()
    file.Close()

    // Atomic rename
    return os.Rename(tmpPath, path)
}
```

## Cleanup

### Expiration

```go
// pkg/hintedhandoff/hintedhandoff.go:42-45
func (h *Hint) IsExpired(retention time.Duration) bool {
    return time.Since(time.Unix(0, h.CreatedAt)) > retention
}
```

### Periodic Cleanup

```go
// pkg/hintedhandoff/hintedhandoff.go:274-299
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
```

## Statistics

```go
// pkg/hintedhandoff/hintedhandoff.go:301-345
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

    for nodeID, hints := range hs.hints {
        stats.TotalHints += len(hints)
        stats.HintsByNode[nodeID] = len(hints)
        // Track oldest/newest...
    }

    return stats
}
```

## Integration with Cluster

### Storing Hints on Write Failure

```go
// In cluster/node.go
func (n *Node) handleWriteFailure(key, value []byte, failedNode string) {
    if n.hintStore != nil && n.config.HintedHandoffEnabled {
        err := n.hintStore.Store(failedNode, key, value, time.Now().UnixNano(), 0)
        if err != nil {
            log.Warn("[HINTED-HANDOFF] Failed to store hint: %v", err)
        }
    }
}
```

### Triggering Delivery on Recovery

```go
// In cluster/node.go - gossip callback
n.gossip.OnJoin(func(member *gossip.Member) {
    // Node came back - deliver hints
    if n.hintedHandoff != nil {
        go n.hintedHandoff.DeliverToNode(member.ID)
    }
})
```

## Configuration Profiles

| Profile | MaxHints | Retention | Interval |
|---------|----------|-----------|----------|
| Balanced | 10,000 | 72 hours | 10s |
| High-Throughput | 5,000 | 24 hours | 5s |
| High-Availability | 50,000 | 168 hours | 10s |

## Best Practices

### Sizing

- **MaxHintsPerNode**: Balance memory vs. data loss risk
- **Retention**: Match expected recovery time + buffer
- **Delivery Interval**: Balance latency vs. overhead

### Monitoring

Key metrics to watch:
- Hints per node (indicates prolonged failures)
- Delivery success rate
- Oldest hint age (indicates stuck deliveries)
- Total hint size (memory pressure)

### Failure Scenarios

| Scenario | Behavior |
|----------|----------|
| Short outage (<1 min) | Hints delivered quickly |
| Extended outage (hours) | Hints accumulate, delivered on recovery |
| Permanent node loss | Hints expire after retention period |
| Hint store full | New hints rejected (ErrMaxHintsReached) |

## Limitations

1. **Not a backup**: Hints are temporary, not persistent storage
2. **Memory pressure**: Large hint counts consume memory
3. **No ordering guarantee**: Hints may be delivered out of order
4. **Single node storage**: Hints stored on one node only

## Related Documentation

- [Quorum Replication](quorum-replication.md) - Sloppy quorum uses hints
- [Gossip Protocol](gossip-protocol.md) - Triggers hint delivery on recovery
- [Anti-Entropy](merkle-trees.md) - Long-term consistency recovery

## References

- DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007
- Cassandra Hinted Handoff: https://cassandra.apache.org/doc/latest/operating/hints.html
