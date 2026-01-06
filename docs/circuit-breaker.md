# Circuit Breaker Pattern

This document describes the circuit breaker pattern implementation used to prevent cascading failures in the kvstore distributed system.

## Overview

The circuit breaker pattern prevents an application from repeatedly trying to execute an operation that's likely to fail. Like an electrical circuit breaker, it "trips" when failures exceed a threshold, and later "tests" if the problem is resolved.

**Location:** `pkg/circuitbreaker/circuitbreaker.go`

## State Machine

```
┌─────────────────────────────────────────────────────────────────┐
│                  Circuit Breaker States                          │
│                                                                  │
│   ┌──────────────┐                                              │
│   │    CLOSED    │ ← Normal operation, requests allowed         │
│   │   (healthy)  │                                              │
│   └──────┬───────┘                                              │
│          │                                                       │
│          │ failures >= FailureThreshold                         │
│          ▼                                                       │
│   ┌──────────────┐                                              │
│   │     OPEN     │ ← Requests blocked immediately               │
│   │   (tripped)  │                                              │
│   └──────┬───────┘                                              │
│          │                                                       │
│          │ timeout elapsed                                       │
│          ▼                                                       │
│   ┌──────────────┐                                              │
│   │  HALF_OPEN   │ ← Testing if service recovered               │
│   │  (testing)   │                                              │
│   └──────┬───────┘                                              │
│          │                                                       │
│     ┌────┴────┐                                                 │
│     │         │                                                 │
│  success   failure                                              │
│     │         │                                                 │
│     ▼         ▼                                                 │
│  CLOSED     OPEN                                                │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

## Implementation

### State Constants

```go
// pkg/circuitbreaker/circuitbreaker.go:22-31
type State int32

const (
    StateClosed   State = iota // All requests allowed
    StateOpen                   // Requests blocked
    StateHalfOpen               // Limited test requests
)
```

### Configuration

```go
// pkg/circuitbreaker/circuitbreaker.go:46-79
type Config struct {
    MaxRequests      uint32        // Requests allowed in half-open
    Interval         time.Duration // Failure counting window
    Timeout          time.Duration // Time before half-open
    HalfOpenTimeout  time.Duration // Max time in half-open
    FailureThreshold uint32        // Failures to open circuit
    SuccessThreshold uint32        // Successes to close circuit
    JitterPercent    int           // Randomness on timeout (0-100)
    OnStateChange    func(from, to State)
}

func DefaultConfig() Config {
    return Config{
        MaxRequests:      3,
        Interval:         10 * time.Second,
        Timeout:          30 * time.Second,
        HalfOpenTimeout:  60 * time.Second,
        FailureThreshold: 5,
        SuccessThreshold: 2,
        JitterPercent:    20,
    }
}
```

### Circuit Breaker Structure

```go
// pkg/circuitbreaker/circuitbreaker.go:113-124
type CircuitBreaker struct {
    name        string
    config      Config

    mu          sync.RWMutex
    state       State
    generation  uint64        // Incremented on state change
    counts      Counts
    expiry      time.Time
    lastFailure time.Time
}

type Counts struct {
    Requests             uint32
    TotalSuccesses       uint32
    TotalFailures        uint32
    ConsecutiveSuccesses uint32
    ConsecutiveFailures  uint32
}
```

## Core Operations

### Execute

```go
// pkg/circuitbreaker/circuitbreaker.go:147-167
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
    // Check context cancellation
    select {
    case <-ctx.Done():
        return ctx.Err()
    default:
    }

    // Check if request is allowed
    generation, err := cb.beforeRequest()
    if err != nil {
        return err // ErrCircuitOpen or ErrTooManyRequests
    }

    // Execute the function
    err = fn()

    // Record result
    cb.afterRequest(generation, err)

    return err
}
```

### Before Request

```go
// pkg/circuitbreaker/circuitbreaker.go:175-200
func (cb *CircuitBreaker) beforeRequest() (uint64, error) {
    cb.mu.Lock()
    defer cb.mu.Unlock()

    state, generation := cb.currentState(time.Now())

    switch state {
    case StateClosed:
        cb.counts.onRequest()
        return generation, nil

    case StateOpen:
        return generation, ErrCircuitOpen

    case StateHalfOpen:
        if cb.counts.Requests >= cb.config.MaxRequests {
            return generation, ErrTooManyRequests
        }
        cb.counts.onRequest()
        return generation, nil
    }

    return generation, nil
}
```

### After Request

```go
// pkg/circuitbreaker/circuitbreaker.go:203-254
func (cb *CircuitBreaker) afterRequest(generation uint64, err error) {
    cb.mu.Lock()
    defer cb.mu.Unlock()

    state, currentGen := cb.currentState(time.Now())

    // Ignore results from previous generation
    if generation != currentGen {
        return
    }

    if err != nil {
        cb.lastFailure = time.Now()
        cb.onFailure(state)
    } else {
        cb.onSuccess(state)
    }
}

func (cb *CircuitBreaker) onSuccess(state State) {
    cb.counts.onSuccess()

    if state == StateHalfOpen {
        if cb.counts.ConsecutiveSuccesses >= cb.config.SuccessThreshold {
            cb.setState(StateClosed)
        }
    }
}

func (cb *CircuitBreaker) onFailure(state State) {
    cb.counts.onFailure()

    switch state {
    case StateClosed:
        if cb.counts.ConsecutiveFailures >= cb.config.FailureThreshold {
            cb.setState(StateOpen)
        }
    case StateHalfOpen:
        // Any failure immediately reopens
        cb.setState(StateOpen)
    }
}
```

## State Transitions

### Checking Current State

```go
// pkg/circuitbreaker/circuitbreaker.go:257-280
func (cb *CircuitBreaker) currentState(now time.Time) (State, uint64) {
    switch cb.state {
    case StateClosed:
        // Check if failure window expired
        if !cb.expiry.IsZero() && cb.expiry.Before(now) {
            cb.toNewGeneration(now)
        }

    case StateOpen:
        // Check if timeout expired → half-open
        if cb.expiry.Before(now) {
            cb.setState(StateHalfOpen)
        }

    case StateHalfOpen:
        // Check if half-open timeout expired
        if cb.config.HalfOpenTimeout > 0 && cb.expiry.Before(now) {
            cb.setState(StateOpen)
        }
    }

    return cb.state, cb.generation
}
```

### Setting State

```go
// pkg/circuitbreaker/circuitbreaker.go:283-331
func (cb *CircuitBreaker) setState(state State) {
    if cb.state == state {
        return
    }

    prev := cb.state
    cb.state = state
    cb.toNewGeneration(time.Now())

    // Call state change callback
    if cb.config.OnStateChange != nil {
        go cb.config.OnStateChange(prev, state)
    }
}

func (cb *CircuitBreaker) toNewGeneration(now time.Time) {
    cb.generation++
    cb.counts.clear()

    switch cb.state {
    case StateClosed:
        cb.expiry = now.Add(cb.config.Interval)

    case StateOpen:
        timeout := cb.config.Timeout
        // Add jitter to prevent thundering herd
        if cb.config.JitterPercent > 0 {
            jitter := float64(timeout) * float64(cb.config.JitterPercent) / 100.0
            offset := time.Duration((rand.Float64() - 0.5) * jitter)
            timeout += offset
        }
        cb.expiry = now.Add(timeout)

    case StateHalfOpen:
        if cb.config.HalfOpenTimeout > 0 {
            cb.expiry = now.Add(cb.config.HalfOpenTimeout)
        }
    }
}
```

## Circuit Breaker Manager

For managing multiple circuit breakers (one per remote node):

```go
// pkg/circuitbreaker/circuitbreaker.go:390-427
type Manager struct {
    mu       sync.RWMutex
    breakers map[string]*CircuitBreaker
    config   Config
}

func NewManager(config Config) *Manager {
    return &Manager{
        breakers: make(map[string]*CircuitBreaker),
        config:   config,
    }
}

func (m *Manager) GetBreaker(nodeID string) *CircuitBreaker {
    m.mu.RLock()
    breaker, exists := m.breakers[nodeID]
    m.mu.RUnlock()

    if exists {
        return breaker
    }

    // Create new breaker
    m.mu.Lock()
    defer m.mu.Unlock()

    // Double-check
    if breaker, exists := m.breakers[nodeID]; exists {
        return breaker
    }

    breaker = NewCircuitBreaker(nodeID, m.config)
    m.breakers[nodeID] = breaker
    return breaker
}
```

## Usage

### Basic Usage

```go
cb := circuitbreaker.NewCircuitBreaker("node-1", circuitbreaker.DefaultConfig())

err := cb.Execute(ctx, func() error {
    return rpcClient.Call(nodeID, request)
})

if errors.Is(err, circuitbreaker.ErrCircuitOpen) {
    // Circuit is open, use fallback
    return fallbackResponse()
}
```

### With Manager

```go
manager := circuitbreaker.NewManager(circuitbreaker.DefaultConfig())

// Get or create breaker for each node
cb := manager.GetBreaker("node-1")
err := cb.Execute(ctx, func() error {
    return rpcClient.Call("node-1", request)
})
```

### Monitoring State Changes

```go
config := circuitbreaker.DefaultConfig()
config.OnStateChange = func(from, to circuitbreaker.State) {
    log.Info("[CIRCUIT-BREAKER] %s: %s → %s", cb.Name(), from, to)
    metrics.CircuitState.WithLabelValues(cb.Name()).Set(float64(to))
}
```

## Statistics

```go
// pkg/circuitbreaker/circuitbreaker.go:361-388
type Stats struct {
    Name                 string
    State                State
    Requests             uint32
    TotalSuccesses       uint32
    TotalFailures        uint32
    ConsecutiveSuccesses uint32
    ConsecutiveFailures  uint32
    LastFailure          time.Time
    StateExpiry          time.Time
}

type ManagerStats struct {
    TotalBreakers int
    Closed        int
    Open          int
    HalfOpen      int
    Breakers      []Stats
}
```

## Jitter for Thundering Herd

When multiple circuit breakers trip simultaneously, they could all try to recover at the same time. Jitter prevents this:

```go
// 20% jitter on 30s timeout → timeout between 27s and 33s
JitterPercent: 20
Timeout:       30 * time.Second

// Actual timeout calculation
jitter := 30s * 0.20 = 6s
offset := random(-3s, +3s)
actual_timeout := 30s + offset  // 27s to 33s
```

## Integration with kvstore

### In Cluster Node

```go
// cluster/node.go
func (n *Node) initCircuitBreaker() {
    n.circuitMgr = circuitbreaker.NewManager(circuitbreaker.Config{
        FailureThreshold: n.config.CircuitBreakerFailureThreshold,
        SuccessThreshold: n.config.CircuitBreakerSuccessThreshold,
        Timeout:          30 * time.Second,
        MaxRequests:      3,
        JitterPercent:    20,
        OnStateChange: func(from, to circuitbreaker.State) {
            if to == circuitbreaker.StateOpen {
                log.Warn("[CIRCUIT-BREAKER] Opened for node")
            }
        },
    })
}

func (n *Node) sendRPC(nodeID string, request *RPCRequest) (*RPCResponse, error) {
    cb := n.circuitMgr.GetBreaker(nodeID)

    var response *RPCResponse
    err := cb.Execute(context.Background(), func() error {
        var err error
        response, err = n.rpcClient.Call(nodeID, request)
        return err
    })

    return response, err
}
```

### Reset on Node Recovery

```go
// When gossip detects node is alive again
n.gossip.OnJoin(func(member *gossip.Member) {
    cb := n.circuitMgr.GetBreaker(member.ID)
    cb.Reset()
})
```

## Configuration Guidelines

### Low-Latency Systems

```go
Config{
    FailureThreshold: 3,
    SuccessThreshold: 1,
    Timeout:          10 * time.Second,
    MaxRequests:      1,
}
```

### High-Throughput Systems

```go
Config{
    FailureThreshold: 10,
    SuccessThreshold: 3,
    Timeout:          60 * time.Second,
    MaxRequests:      5,
}
```

### Unstable Networks

```go
Config{
    FailureThreshold: 15,
    SuccessThreshold: 5,
    Timeout:          120 * time.Second,
    MaxRequests:      10,
    JitterPercent:    30,
}
```

## Related Documentation

- [Connection Pooling](connection-pooling.md) - Connection management
- [Gossip Protocol](gossip-protocol.md) - Node failure detection
- [Hinted Handoff](hinted-handoff.md) - Write availability during failures

## References

- Michael Nygard, "Release It!", 2nd Edition
- Martin Fowler, "CircuitBreaker": https://martinfowler.com/bliki/CircuitBreaker.html
- Netflix Hystrix (archived): https://github.com/Netflix/Hystrix
