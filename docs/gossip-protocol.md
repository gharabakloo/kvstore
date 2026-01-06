# Gossip Protocol

This document describes the SWIM-based gossip protocol used for cluster membership and failure detection in the kvstore distributed system.

## Overview

Gossip protocols provide decentralized, eventually-consistent cluster membership. Each node maintains its view of the cluster and periodically exchanges state with random peers, allowing information to spread "like gossip" through the network.

**Location:** `pkg/gossip/gossip.go`

## Key Features

- **Decentralized**: No single point of failure
- **Scalable**: O(log n) convergence with n nodes
- **Robust**: Tolerates network partitions and node failures
- **Efficient**: Low bandwidth overhead

## Node States

```
┌─────────────────────────────────────────────────────────────────┐
│                     Node State Machine                           │
│                                                                  │
│    ┌──────────┐     miss pings     ┌───────────┐                │
│    │  ALIVE   │ ─────────────────→ │  SUSPECT  │                │
│    └──────────┘                    └───────────┘                │
│         ↑                               │                        │
│         │ ping received                 │ confirm dead           │
│         │                               ▼                        │
│         │                          ┌─────────┐                   │
│         └────────────────────────  │  DEAD   │                   │
│                                    └─────────┘                   │
│                                         │                        │
│                                         │ graceful               │
│                                         ▼                        │
│                                    ┌─────────┐                   │
│                                    │  LEFT   │                   │
│                                    └─────────┘                   │
└─────────────────────────────────────────────────────────────────┘
```

| State | Description | Action |
|-------|-------------|--------|
| `ALIVE` | Node is healthy and responding | Include in operations |
| `SUSPECT` | Missed pings, possibly down | Indirect probes, warn |
| `DEAD` | Confirmed dead | Exclude from operations |
| `LEFT` | Gracefully departed | Clean up resources |

## Protocol Implementation

### Member Structure

```go
// pkg/gossip/gossip.go:25-35
type Member struct {
    ID        string            `json:"id"`
    Address   string            `json:"address"`
    Port      int               `json:"port"`
    State     NodeState         `json:"state"`
    Heartbeat uint64            `json:"heartbeat"`
    Metadata  map[string]string `json:"metadata"`
    LastSeen  time.Time         `json:"last_seen"`
}
```

### Gossip Configuration

```go
// pkg/gossip/gossip.go:45-60
type Config struct {
    BindAddr       string        // Local bind address
    BindPort       int           // UDP port for gossip
    Seeds          []string      // Initial nodes to contact
    GossipInterval time.Duration // How often to gossip (default: 1s)
    GossipFanout   int           // Nodes to gossip per round (default: 3)
    SuspectTimeout time.Duration // Time before suspect (default: 5s)
    DeadTimeout    time.Duration // Time before dead (default: 30s)
    SyncInterval   time.Duration // Full state sync interval (default: 30s)
}
```

### Gossip Structure

```go
// pkg/gossip/gossip.go:70-90
type Gossip struct {
    config   *Config
    localID  string
    members  map[string]*Member
    mu       sync.RWMutex

    // Networking
    udpConn  *net.UDPConn

    // Callbacks
    onJoin   func(member *Member)
    onLeave  func(member *Member)
    onUpdate func(member *Member)

    // Lifecycle
    stopCh   chan struct{}
    wg       sync.WaitGroup
}
```

## Gossip Rounds

Each gossip round:

1. **Select Targets**: Pick random nodes (fanout count)
2. **Send State**: Share known member states
3. **Receive Updates**: Process incoming gossip
4. **Update Local State**: Merge received information
5. **Detect Failures**: Mark unresponsive nodes as suspect

```go
// pkg/gossip/gossip.go:150-180
func (g *Gossip) gossipRound() {
    g.mu.RLock()
    targets := g.selectRandomNodes(g.config.GossipFanout)
    localState := g.getLocalState()
    g.mu.RUnlock()

    for _, target := range targets {
        go g.sendGossip(target, localState)
    }
}

func (g *Gossip) selectRandomNodes(count int) []*Member {
    var alive []*Member
    for _, m := range g.members {
        if m.State == StateAlive && m.ID != g.localID {
            alive = append(alive, m)
        }
    }

    // Fisher-Yates shuffle, take first 'count'
    rand.Shuffle(len(alive), func(i, j int) {
        alive[i], alive[j] = alive[j], alive[i]
    })

    if len(alive) < count {
        return alive
    }
    return alive[:count]
}
```

## Failure Detection

### SWIM Protocol

Based on the SWIM (Scalable Weakly-consistent Infection-style Membership) protocol:

```
Node A detects Node C might be down:

1. Direct Probe:    A ──ping──→ C (no response)
2. Indirect Probe:  A ──"ping C"──→ B ──ping──→ C
3. If still no response, mark C as SUSPECT
4. After SuspectTimeout without response, mark DEAD
```

### Implementation

```go
// pkg/gossip/gossip.go:200-240
func (g *Gossip) checkMemberHealth() {
    now := time.Now()

    g.mu.Lock()
    defer g.mu.Unlock()

    for _, member := range g.members {
        if member.ID == g.localID {
            continue
        }

        elapsed := now.Sub(member.LastSeen)

        switch member.State {
        case StateAlive:
            if elapsed > g.config.SuspectTimeout {
                g.transitionTo(member, StateSuspect)
            }

        case StateSuspect:
            if elapsed > g.config.DeadTimeout {
                g.transitionTo(member, StateDead)
            }
        }
    }
}

func (g *Gossip) transitionTo(member *Member, newState NodeState) {
    oldState := member.State
    member.State = newState

    log.Info("[GOSSIP] Node %s: %s → %s", member.ID, oldState, newState)

    if newState == StateDead && g.onLeave != nil {
        go g.onLeave(member)
    }
}
```

## State Propagation

### Heartbeat Versioning

Each node maintains a monotonically increasing heartbeat counter:

```go
// pkg/gossip/gossip.go:260-275
func (g *Gossip) incrementHeartbeat() {
    g.mu.Lock()
    local := g.members[g.localID]
    local.Heartbeat++
    local.LastSeen = time.Now()
    g.mu.Unlock()
}
```

**Merge Rule**: When receiving state, accept if:
- Heartbeat is higher, OR
- State indicates death (higher priority)

```go
// pkg/gossip/gossip.go:280-310
func (g *Gossip) mergeState(remote *Member) bool {
    g.mu.Lock()
    defer g.mu.Unlock()

    local, exists := g.members[remote.ID]
    if !exists {
        // New node discovered
        g.members[remote.ID] = remote
        if g.onJoin != nil {
            go g.onJoin(remote)
        }
        return true
    }

    // Compare versions
    if remote.Heartbeat > local.Heartbeat {
        g.members[remote.ID] = remote
        if g.onUpdate != nil {
            go g.onUpdate(remote)
        }
        return true
    }

    // Accept dead state even with same heartbeat
    if remote.State == StateDead && local.State != StateDead {
        g.members[remote.ID] = remote
        return true
    }

    return false
}
```

## Metadata Exchange

Nodes can store custom metadata that propagates with gossip:

```go
// pkg/gossip/gossip.go:320-335
func (g *Gossip) SetMetadata(key, value string) {
    g.mu.Lock()
    local := g.members[g.localID]
    if local.Metadata == nil {
        local.Metadata = make(map[string]string)
    }
    local.Metadata[key] = value
    local.Heartbeat++ // Trigger propagation
    g.mu.Unlock()
}

func (g *Gossip) GetMetadata(nodeID, key string) (string, bool) {
    g.mu.RLock()
    defer g.mu.RUnlock()

    member, ok := g.members[nodeID]
    if !ok {
        return "", false
    }
    value, ok := member.Metadata[key]
    return value, ok
}
```

**Common Metadata:**
- `rpc_addr`: RPC server address for inter-node communication
- `version`: Node software version
- `datacenter`: Datacenter identifier
- `rack`: Rack location for topology awareness

## Cluster Joining

### Bootstrap Process

```go
// pkg/gossip/gossip.go:350-385
func (g *Gossip) Join(seeds []string) error {
    // Add self to members
    self := &Member{
        ID:        g.localID,
        Address:   g.config.BindAddr,
        Port:      g.config.BindPort,
        State:     StateAlive,
        Heartbeat: 1,
        LastSeen:  time.Now(),
    }
    g.members[g.localID] = self

    // Contact seed nodes
    for _, seed := range seeds {
        go func(addr string) {
            state, err := g.requestFullState(addr)
            if err != nil {
                log.Warn("[GOSSIP] Failed to contact seed %s: %v", addr, err)
                return
            }

            for _, member := range state {
                g.mergeState(member)
            }
        }(seed)
    }

    return nil
}
```

### Full State Sync

Periodic full state synchronization ensures consistency:

```go
// pkg/gossip/gossip.go:400-420
func (g *Gossip) fullStateSync() {
    g.mu.RLock()
    var target *Member
    for _, m := range g.members {
        if m.State == StateAlive && m.ID != g.localID {
            target = m
            break
        }
    }
    localState := g.getAllMemberState()
    g.mu.RUnlock()

    if target == nil {
        return
    }

    // Exchange full state
    remoteState, err := g.exchangeFullState(target, localState)
    if err != nil {
        return
    }

    for _, member := range remoteState {
        g.mergeState(member)
    }
}
```

## Convergence

### Time Complexity

Gossip spreads information in O(log n) rounds:

| Cluster Size | Expected Rounds | Time (1s interval) |
|-------------|-----------------|-------------------|
| 10 nodes | ~4 rounds | ~4 seconds |
| 100 nodes | ~7 rounds | ~7 seconds |
| 1000 nodes | ~10 rounds | ~10 seconds |

### Bandwidth

Per-node bandwidth: O(fanout * state_size)

With default settings:
- Fanout: 3 nodes
- State per member: ~200 bytes
- Cluster of 100 nodes: ~60KB/second per node

## Event Callbacks

Register callbacks for membership changes:

```go
// pkg/gossip/gossip.go:450-470
func (g *Gossip) OnJoin(callback func(*Member)) {
    g.onJoin = callback
}

func (g *Gossip) OnLeave(callback func(*Member)) {
    g.onLeave = callback
}

func (g *Gossip) OnUpdate(callback func(*Member)) {
    g.onUpdate = callback
}
```

**Usage in kvstore:**

```go
// In cluster/node.go
gossip.OnLeave(func(member *Member) {
    // Trigger hinted handoff delivery
    if hintedHandoff != nil {
        hintedHandoff.DeliverToNode(member.ID)
    }

    // Update consistent hash ring
    ring.RemoveNode(member.ID)
})

gossip.OnJoin(func(member *Member) {
    // Add to ring
    ring.AddNode(&Node{
        ID:      member.ID,
        Address: member.Metadata["rpc_addr"],
    })
})
```

## Configuration Recommendations

### Small Clusters (3-10 nodes)

```go
Config{
    GossipInterval: 1 * time.Second,
    GossipFanout:   2,
    SuspectTimeout: 3 * time.Second,
    DeadTimeout:    10 * time.Second,
}
```

### Large Clusters (100+ nodes)

```go
Config{
    GossipInterval: 1 * time.Second,
    GossipFanout:   4,
    SuspectTimeout: 10 * time.Second,
    DeadTimeout:    60 * time.Second,
}
```

### High-Latency Networks

```go
Config{
    GossipInterval: 2 * time.Second,
    GossipFanout:   3,
    SuspectTimeout: 15 * time.Second,
    DeadTimeout:    90 * time.Second,
}
```

## Related Documentation

- [Consistent Hashing](consistent-hashing.md) - Ring membership updates
- [Hinted Handoff](hinted-handoff.md) - Node recovery triggers delivery
- [Circuit Breaker](circuit-breaker.md) - Failure detection coordination

## References

- Das et al., "SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol", DSN 2002
- HashiCorp Serf: https://www.serf.io/docs/internals/gossip.html
- Cassandra Gossip: https://cassandra.apache.org/doc/latest/architecture/gossip.html
