# Connection Pooling

This document describes the connection pool implementation used for efficient RPC communication between cluster nodes.

## Overview

Connection pooling eliminates the overhead of establishing new TCP connections for each RPC call. By reusing connections, we avoid the 2-5ms TCP handshake latency per request.

**Location:** `pkg/connpool/pool.go`

## Why Connection Pooling?

### Without Pooling

```
Request 1: TCP handshake (2ms) + RPC (5ms) = 7ms
Request 2: TCP handshake (2ms) + RPC (5ms) = 7ms
Request 3: TCP handshake (2ms) + RPC (5ms) = 7ms
                                      Total: 21ms
```

### With Pooling

```
Request 1: TCP handshake (2ms) + RPC (5ms) = 7ms  (create)
Request 2: RPC (5ms) = 5ms                        (reuse)
Request 3: RPC (5ms) = 5ms                        (reuse)
                                      Total: 17ms (19% faster)
```

At high request rates, savings are substantial.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                       ConnPool                                   │
│                                                                  │
│   ┌─────────────────────────────────────────────────────────┐   │
│   │                    Host Pools                            │   │
│   │                                                          │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   │   │
│   │  │  node-1:7000 │  │  node-2:7000 │  │  node-3:7000 │   │   │
│   │  ├──────────────┤  ├──────────────┤  ├──────────────┤   │   │
│   │  │ idle: [c,c,c]│  │ idle: [c,c]  │  │ idle: []     │   │   │
│   │  │ active: 2    │  │ active: 5    │  │ active: 1    │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────┘   │   │
│   │                                                          │   │
│   └─────────────────────────────────────────────────────────┘   │
│                                                                  │
│   Background: Health check worker                                │
└─────────────────────────────────────────────────────────────────┘
```

## Implementation

### Configuration

```go
// pkg/connpool/pool.go:38-63
type Config struct {
    MaxIdlePerHost      int           // Idle connections per host
    MaxActivePerHost    int           // Max active per host (0 = unlimited)
    IdleTimeout         time.Duration // Close idle connections after
    MaxLifetime         time.Duration // Max connection lifetime
    DialTimeout         time.Duration // Timeout for new connections
    HealthCheckInterval time.Duration // Health check frequency
    WaitTimeout         time.Duration // Wait time when pool exhausted
}

func DefaultConfig() Config {
    return Config{
        MaxIdlePerHost:      10,
        MaxActivePerHost:    50,
        IdleTimeout:         90 * time.Second,
        MaxLifetime:         5 * time.Minute,
        DialTimeout:         5 * time.Second,
        HealthCheckInterval: 30 * time.Second,
        WaitTimeout:         5 * time.Second,
    }
}
```

### Connection Wrapper

```go
// pkg/connpool/pool.go:78-87
type Connection struct {
    conn       net.Conn
    createdAt  time.Time
    lastUsedAt time.Time
    usageCount int64
    pool       *ConnPool
    host       string
    closed     atomic.Bool
}
```

### Host Pool

```go
// pkg/connpool/pool.go:154-167
type hostPool struct {
    host    string
    conns   chan *Connection  // Idle connections
    active  atomic.Int32      // Currently in use
    created atomic.Int64
    reused  atomic.Int64
    closed  atomic.Int64
    config  Config
    factory func() (net.Conn, error)
    closing atomic.Bool
}
```

### Main Pool

```go
// pkg/connpool/pool.go:323-336
type ConnPool struct {
    config Config
    pools  sync.Map // host → *hostPool
    closed atomic.Bool

    // Statistics
    healthFails atomic.Int64
    timeouts    atomic.Int64

    // Background worker
    stopCh chan struct{}
    wg     sync.WaitGroup
}
```

## Getting Connections

```go
// pkg/connpool/pool.go:362-386
func (cp *ConnPool) Get(ctx context.Context, host string) (*Connection, error) {
    if cp.closed.Load() {
        return nil, ErrPoolClosed
    }

    // Get or create host pool
    poolInterface, _ := cp.pools.LoadOrStore(host, newHostPool(host, cp.config))
    pool := poolInterface.(*hostPool)

    conn, err := pool.get(ctx)
    if err != nil {
        if errors.Is(err, context.DeadlineExceeded) {
            cp.timeouts.Add(1)
        }
        return nil, err
    }

    conn.pool = cp
    return conn, nil
}
```

### Host Pool Get

```go
// pkg/connpool/pool.go:183-216
func (hp *hostPool) get(ctx context.Context) (*Connection, error) {
    if hp.closing.Load() {
        return nil, ErrPoolClosed
    }

    // Try idle pool first (non-blocking)
    select {
    case conn := <-hp.conns:
        if conn.IsHealthy() && !hp.isExpired(conn) {
            hp.active.Add(1)
            hp.reused.Add(1)
            conn.usageCount++
            return conn, nil
        }
        // Unhealthy/expired - close and create new
        conn.conn.Close()
        hp.closed.Add(1)
    default:
    }

    // Check capacity
    if hp.config.MaxActivePerHost > 0 {
        if hp.active.Load() >= int32(hp.config.MaxActivePerHost) {
            return hp.waitForConnection(ctx)
        }
    }

    // Create new connection
    return hp.create()
}
```

### Creating Connections

```go
// pkg/connpool/pool.go:219-236
func (hp *hostPool) create() (*Connection, error) {
    rawConn, err := hp.factory()
    if err != nil {
        return nil, fmt.Errorf("dial %s: %w", hp.host, err)
    }

    conn := &Connection{
        conn:       rawConn,
        createdAt:  time.Now(),
        lastUsedAt: time.Now(),
        host:       hp.host,
    }

    hp.active.Add(1)
    hp.created.Add(1)

    return conn, nil
}
```

## Returning Connections

```go
// pkg/connpool/pool.go:94-99
func (c *Connection) Close() error {
    c.lastUsedAt = time.Now()
    return c.pool.put(c)
}

// pkg/connpool/pool.go:275-296
func (hp *hostPool) put(conn *Connection) error {
    hp.active.Add(-1)

    // Check if should close
    if hp.closing.Load() || conn.closed.Load() || hp.isExpired(conn) {
        conn.conn.Close()
        hp.closed.Add(1)
        return nil
    }

    // Try to return to pool (non-blocking)
    select {
    case hp.conns <- conn:
        return nil
    default:
        // Pool full - close
        conn.conn.Close()
        hp.closed.Add(1)
        return nil
    }
}
```

## Connection Lifecycle

### Expiration Check

```go
// pkg/connpool/pool.go:299-307
func (hp *hostPool) isExpired(conn *Connection) bool {
    if hp.config.MaxLifetime > 0 && time.Since(conn.createdAt) > hp.config.MaxLifetime {
        return true
    }
    if hp.config.IdleTimeout > 0 && time.Since(conn.lastUsedAt) > hp.config.IdleTimeout {
        return true
    }
    return false
}
```

### Health Check

```go
// pkg/connpool/pool.go:108-132
func (c *Connection) IsHealthy() bool {
    if c.closed.Load() {
        return false
    }

    // Quick read test with short timeout
    c.conn.SetReadDeadline(time.Now().Add(1 * time.Millisecond))
    buf := make([]byte, 1)
    _, err := c.conn.Read(buf)
    c.conn.SetReadDeadline(time.Time{})

    // Healthy if: timeout (no data) or EOF (graceful close detection)
    if err == nil {
        return false // Unexpected data
    }

    netErr, ok := err.(net.Error)
    return (ok && netErr.Timeout()) || err == io.EOF
}
```

### Mark Unusable

```go
// pkg/connpool/pool.go:102-105
func (c *Connection) MarkUnusable() {
    c.closed.Store(true)
}
```

Use when an error indicates connection corruption.

## Background Health Checks

```go
// pkg/connpool/pool.go:472-495
func (cp *ConnPool) healthCheckWorker() {
    defer cp.wg.Done()

    ticker := time.NewTicker(cp.config.HealthCheckInterval)
    defer ticker.Stop()

    for {
        select {
        case <-ticker.C:
            cp.healthCheckOnce()
        case <-cp.stopCh:
            return
        }
    }
}

func (cp *ConnPool) healthCheckOnce() {
    cp.pools.Range(func(key, value interface{}) bool {
        pool := value.(*hostPool)
        cp.healthCheckPool(pool)
        return true
    })
}
```

## Waiting for Connections

```go
// pkg/connpool/pool.go:239-273
func (hp *hostPool) waitForConnection(ctx context.Context) (*Connection, error) {
    timeout := hp.config.WaitTimeout
    if timeout == 0 {
        return nil, ErrPoolExhausted
    }

    deadline := time.Now().Add(timeout)
    ticker := time.NewTicker(50 * time.Millisecond)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        case <-ticker.C:
            select {
            case conn := <-hp.conns:
                if conn.IsHealthy() && !hp.isExpired(conn) {
                    hp.active.Add(1)
                    hp.reused.Add(1)
                    return conn, nil
                }
                conn.conn.Close()
                hp.closed.Add(1)
            default:
            }

            if time.Now().After(deadline) {
                return nil, ErrPoolExhausted
            }
        }
    }
}
```

## Statistics

```go
// pkg/connpool/pool.go:20-35
type PoolStats struct {
    Active      int32 // Currently in use
    Idle        int32 // In pool
    Created     int64 // Total created
    Reused      int64 // Total reused
    Closed      int64 // Total closed
    Timeouts    int64 // Acquisition timeouts
    HealthFails int64 // Failed health checks
}

// pkg/connpool/pool.go:406-423
func (cp *ConnPool) Stats() PoolStats {
    stats := PoolStats{
        Timeouts:    cp.timeouts.Load(),
        HealthFails: cp.healthFails.Load(),
    }

    cp.pools.Range(func(key, value interface{}) bool {
        pool := value.(*hostPool)
        stats.Active += pool.active.Load()
        stats.Idle += int32(len(pool.conns))
        stats.Created += pool.created.Load()
        stats.Reused += pool.reused.Load()
        stats.Closed += pool.closed.Load()
        return true
    })

    return stats
}
```

## Usage

### Basic Usage

```go
pool := connpool.New(connpool.DefaultConfig())
defer pool.Close()

conn, err := pool.Get(ctx, "node-1:7000")
if err != nil {
    return err
}
defer conn.Close()

// Use conn.Conn() for I/O
rawConn := conn.Conn()
rawConn.Write(request)
rawConn.Read(response)
```

### Handling Errors

```go
conn, err := pool.Get(ctx, "node-1:7000")
if err != nil {
    return err
}

err = doRPC(conn.Conn())
if err != nil {
    // Mark connection as unusable
    conn.MarkUnusable()
}
conn.Close() // Returns to pool or closes
```

### Removing Dead Hosts

```go
// When a node permanently leaves
pool.RemoveHost("node-1:7000")
```

## Configuration Guidelines

### Low-Latency

```go
Config{
    MaxIdlePerHost:      20,
    MaxActivePerHost:    100,
    IdleTimeout:         30 * time.Second,
    DialTimeout:         2 * time.Second,
    HealthCheckInterval: 10 * time.Second,
}
```

### Resource-Constrained

```go
Config{
    MaxIdlePerHost:      5,
    MaxActivePerHost:    20,
    IdleTimeout:         60 * time.Second,
    MaxLifetime:         2 * time.Minute,
}
```

### High-Throughput

```go
Config{
    MaxIdlePerHost:      50,
    MaxActivePerHost:    200,
    IdleTimeout:         120 * time.Second,
    WaitTimeout:         10 * time.Second,
}
```

## Integration with kvstore

```go
// In cluster/node.go
func (n *Node) initConnPool() {
    n.connPool = connpool.New(connpool.Config{
        MaxIdlePerHost:      n.config.ConnectionPoolSize,
        MaxActivePerHost:    n.config.MaxConcurrentRPCs,
        IdleTimeout:         90 * time.Second,
        DialTimeout:         5 * time.Second,
        HealthCheckInterval: 30 * time.Second,
    })
}

func (n *Node) sendRPC(nodeID string, req *Request) (*Response, error) {
    addr := n.getNodeAddress(nodeID)

    conn, err := n.connPool.Get(context.Background(), addr)
    if err != nil {
        return nil, err
    }
    defer conn.Close()

    // Write request
    encoder := json.NewEncoder(conn.Conn())
    if err := encoder.Encode(req); err != nil {
        conn.MarkUnusable()
        return nil, err
    }

    // Read response
    var resp Response
    decoder := json.NewDecoder(conn.Conn())
    if err := decoder.Decode(&resp); err != nil {
        conn.MarkUnusable()
        return nil, err
    }

    return &resp, nil
}
```

## Related Documentation

- [Circuit Breaker](circuit-breaker.md) - Failure handling
- [Gossip Protocol](gossip-protocol.md) - Node discovery for pool management

## References

- Go database/sql connection pooling
- Apache Commons Pool: https://commons.apache.org/proper/commons-pool/
