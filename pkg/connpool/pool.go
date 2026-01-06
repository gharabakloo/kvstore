// Package connpool implements a connection pool for RPC connections.
// This significantly reduces latency by reusing TCP connections instead of
// creating new ones for each request (eliminates 2-5ms TCP handshake overhead).
package connpool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

var (
	ErrPoolClosed    = errors.New("connection pool is closed")
	ErrConnClosed    = errors.New("connection is closed")
	ErrPoolExhausted = errors.New("connection pool exhausted")
	ErrInvalidAddr   = errors.New("invalid address")
)

// PoolStats holds connection pool statistics.
type PoolStats struct {
	Active      int32 // Currently in use
	Idle        int32 // Currently idle in pool
	Created     int64 // Total connections created
	Reused      int64 // Total connections reused
	Closed      int64 // Total connections closed
	Timeouts    int64 // Connection acquisition timeouts
	HealthFails int64 // Health check failures
}

// Config holds connection pool configuration.
type Config struct {
	// MaxIdlePerHost is the maximum number of idle connections per host
	MaxIdlePerHost int

	// MaxActivePerHost is the maximum number of active connections per host
	// 0 means unlimited
	MaxActivePerHost int

	// IdleTimeout is how long a connection can be idle before being closed
	IdleTimeout time.Duration

	// MaxLifetime is the maximum lifetime of a connection
	// After this duration, connections are closed even if healthy
	MaxLifetime time.Duration

	// DialTimeout is the timeout for establishing new connections
	DialTimeout time.Duration

	// HealthCheckInterval is how often to health check idle connections
	// 0 disables background health checks
	HealthCheckInterval time.Duration

	// WaitTimeout is how long to wait for a connection when pool is exhausted
	// 0 means return error immediately
	WaitTimeout time.Duration
}

// DefaultConfig returns a sensible default configuration.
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

// Connection wraps a net.Conn with metadata.
type Connection struct {
	conn       net.Conn
	createdAt  time.Time
	lastUsedAt time.Time
	usageCount int64
	pool       *ConnPool
	host       string
	closed     atomic.Bool
}

// Conn returns the underlying net.Conn.
func (c *Connection) Conn() net.Conn {
	return c.conn
}

// Close returns the connection to the pool or closes it if pool is closed.
func (c *Connection) Close() error {
	// Always call put() to properly handle the connection
	// The put() method will check if it's marked unusable and close it
	c.lastUsedAt = time.Now()
	return c.pool.put(c)
}

// MarkUnusable marks the connection as unusable (will be closed instead of pooled).
func (c *Connection) MarkUnusable() {
	c.closed.Store(true)
}

// IsHealthy performs a quick health check on the connection.
func (c *Connection) IsHealthy() bool {
	if c.closed.Load() {
		return false
	}

	// Check if connection is still alive by setting a very short read deadline
	// and attempting to peek at the next byte
	c.conn.SetReadDeadline(time.Now().Add(1 * time.Millisecond))
	buf := make([]byte, 1)
	_, err := c.conn.Read(buf)

	// Clear deadline
	c.conn.SetReadDeadline(time.Time{})

	// Connection is healthy if we got timeout (no data) or EOF (graceful close detection)
	// Any other error means connection is broken
	if err == nil {
		// Got data unexpectedly - this shouldn't happen in our protocol
		// Put the byte back by wrapping connection? For now, mark unhealthy
		return false
	}

	netErr, ok := err.(net.Error)
	return (ok && netErr.Timeout()) || err == io.EOF
}

// Stats returns connection statistics.
func (c *Connection) Stats() ConnectionStats {
	return ConnectionStats{
		CreatedAt:  c.createdAt,
		LastUsedAt: c.lastUsedAt,
		UsageCount: c.usageCount,
		Age:        time.Since(c.createdAt),
		IdleTime:   time.Since(c.lastUsedAt),
	}
}

// ConnectionStats holds statistics for a single connection.
type ConnectionStats struct {
	CreatedAt  time.Time
	LastUsedAt time.Time
	UsageCount int64
	Age        time.Duration
	IdleTime   time.Duration
}

// hostPool manages connections to a single host.
type hostPool struct {
	host    string
	conns   chan *Connection
	active  atomic.Int32
	created atomic.Int64
	reused  atomic.Int64
	closed  atomic.Int64
	config  Config
	factory func() (net.Conn, error)
	closing atomic.Bool
	waiters chan struct{} // Semaphore for waiting goroutines
}

// newHostPool creates a new pool for a specific host.
func newHostPool(host string, config Config) *hostPool {
	hp := &hostPool{
		host:    host,
		conns:   make(chan *Connection, config.MaxIdlePerHost),
		config:  config,
		waiters: make(chan struct{}, config.MaxActivePerHost),
		factory: func() (net.Conn, error) {
			return net.DialTimeout("tcp", host, config.DialTimeout)
		},
	}
	return hp
}

// get retrieves a connection from the pool or creates a new one.
func (hp *hostPool) get(ctx context.Context) (*Connection, error) {
	if hp.closing.Load() {
		return nil, ErrPoolClosed
	}

	// Try to get from idle pool first (non-blocking)
	select {
	case conn := <-hp.conns:
		// Got a pooled connection - verify it's healthy
		if conn.IsHealthy() && !hp.isExpired(conn) {
			hp.active.Add(1)
			hp.reused.Add(1)
			conn.usageCount++
			return conn, nil
		}
		// Connection is unhealthy or expired, close it and create new one
		conn.conn.Close()
		hp.closed.Add(1)
	default:
		// No idle connections available
	}

	// Check if we can create a new connection (respects MaxActivePerHost)
	if hp.config.MaxActivePerHost > 0 {
		currentActive := hp.active.Load()
		if currentActive >= int32(hp.config.MaxActivePerHost) {
			// Pool exhausted - wait for a connection to be returned
			return hp.waitForConnection(ctx)
		}
	}

	// Create new connection
	return hp.create()
}

// create creates a new connection.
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

// waitForConnection waits for a connection to become available.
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
			// Try to get a connection again
			select {
			case conn := <-hp.conns:
				if conn.IsHealthy() && !hp.isExpired(conn) {
					hp.active.Add(1)
					hp.reused.Add(1)
					conn.usageCount++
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

// put returns a connection to the pool.
func (hp *hostPool) put(conn *Connection) error {
	hp.active.Add(-1)

	if hp.closing.Load() || conn.closed.Load() || hp.isExpired(conn) {
		conn.conn.Close()
		hp.closed.Add(1)
		return nil
	}

	// Try to return to pool (non-blocking)
	select {
	case hp.conns <- conn:
		// Successfully returned to pool
		return nil
	default:
		// Pool is full, close the connection
		conn.conn.Close()
		hp.closed.Add(1)
		return nil
	}
}

// isExpired checks if a connection has exceeded its lifetime or idle timeout.
func (hp *hostPool) isExpired(conn *Connection) bool {
	if hp.config.MaxLifetime > 0 && time.Since(conn.createdAt) > hp.config.MaxLifetime {
		return true
	}
	if hp.config.IdleTimeout > 0 && time.Since(conn.lastUsedAt) > hp.config.IdleTimeout {
		return true
	}
	return false
}

// close closes all connections in the pool.
// Safe to call multiple times.
func (hp *hostPool) close() {
	// Use atomic swap to ensure we only close once
	if hp.closing.Swap(true) {
		return // Already closing/closed
	}
	close(hp.conns)
	for conn := range hp.conns {
		conn.conn.Close()
		hp.closed.Add(1)
	}
}

// ConnPool manages connection pools for multiple hosts.
type ConnPool struct {
	config Config
	pools  sync.Map // host -> *hostPool
	closed atomic.Bool

	// Statistics
	healthFails atomic.Int64
	timeouts    atomic.Int64

	// Background worker
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new connection pool.
func New(config Config) *ConnPool {
	if config.MaxIdlePerHost <= 0 {
		config.MaxIdlePerHost = 10
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = 5 * time.Second
	}

	cp := &ConnPool{
		config: config,
		stopCh: make(chan struct{}),
	}

	// Start background health check worker if enabled
	if config.HealthCheckInterval > 0 {
		cp.wg.Add(1)
		go cp.healthCheckWorker()
	}

	return cp
}

// Get retrieves a connection to the specified host.
func (cp *ConnPool) Get(ctx context.Context, host string) (*Connection, error) {
	if cp.closed.Load() {
		return nil, ErrPoolClosed
	}

	if host == "" {
		return nil, ErrInvalidAddr
	}

	// Get or create host pool
	poolInterface, _ := cp.pools.LoadOrStore(host, newHostPool(host, cp.config))
	pool := poolInterface.(*hostPool)
	pool.config = cp.config // Update config in case it changed

	conn, err := pool.get(ctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrPoolExhausted) {
			cp.timeouts.Add(1)
		}
		return nil, err
	}

	conn.pool = cp
	return conn, nil
}

// put returns a connection to its host pool.
func (cp *ConnPool) put(conn *Connection) error {
	if cp.closed.Load() {
		conn.conn.Close()
		return ErrPoolClosed
	}

	poolInterface, ok := cp.pools.Load(conn.host)
	if !ok {
		conn.conn.Close()
		return nil
	}

	pool := poolInterface.(*hostPool)
	return pool.put(conn)
}

// Stats returns overall pool statistics.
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

// HostStats returns statistics for a specific host.
func (cp *ConnPool) HostStats(host string) *HostPoolStats {
	poolInterface, ok := cp.pools.Load(host)
	if !ok {
		return nil
	}

	pool := poolInterface.(*hostPool)
	return &HostPoolStats{
		Host:    host,
		Active:  pool.active.Load(),
		Idle:    int32(len(pool.conns)),
		Created: pool.created.Load(),
		Reused:  pool.reused.Load(),
		Closed:  pool.closed.Load(),
	}
}

// HostPoolStats holds statistics for a single host pool.
type HostPoolStats struct {
	Host    string
	Active  int32
	Idle    int32
	Created int64
	Reused  int64
	Closed  int64
}

// Close closes all connection pools.
func (cp *ConnPool) Close() error {
	if cp.closed.Swap(true) {
		return ErrPoolClosed
	}

	close(cp.stopCh)
	cp.wg.Wait()

	cp.pools.Range(func(key, value interface{}) bool {
		pool := value.(*hostPool)
		pool.close()
		return true
	})

	return nil
}

// healthCheckWorker periodically checks and closes unhealthy idle connections.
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

// healthCheckOnce performs one round of health checks on all pools.
func (cp *ConnPool) healthCheckOnce() {
	cp.pools.Range(func(key, value interface{}) bool {
		pool := value.(*hostPool)
		cp.healthCheckPool(pool)
		return true
	})
}

// healthCheckPool checks all idle connections in a pool.
func (cp *ConnPool) healthCheckPool(pool *hostPool) {
	// Check up to MaxIdlePerHost connections
	for i := 0; i < pool.config.MaxIdlePerHost; i++ {
		select {
		case conn := <-pool.conns:
			if !conn.IsHealthy() || pool.isExpired(conn) {
				conn.conn.Close()
				pool.closed.Add(1)
				cp.healthFails.Add(1)
			} else {
				// Connection is healthy, return to pool
				select {
				case pool.conns <- conn:
				default:
					// Pool somehow got full, close connection
					conn.conn.Close()
					pool.closed.Add(1)
				}
			}
		default:
			// No more connections in pool
			return
		}
	}
}

// RemoveHost removes all connections for a specific host.
// Useful when a node is permanently removed from the cluster.
func (cp *ConnPool) RemoveHost(host string) {
	poolInterface, ok := cp.pools.LoadAndDelete(host)
	if !ok {
		return
	}

	pool := poolInterface.(*hostPool)
	pool.close()
	log.Debug("[CONNPOOL] Removed pool for host %s", host)
}

// Len returns the number of hosts with active pools.
func (cp *ConnPool) Len() int {
	count := 0
	cp.pools.Range(func(key, value interface{}) bool {
		count++
		return true
	})
	return count
}
