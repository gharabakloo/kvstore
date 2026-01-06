package connpool

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// TestConnectionPool tests basic pool operations
func TestConnectionPool(t *testing.T) {
	// Start a test server
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	pool := New(config)
	defer pool.Close()

	// Get a connection
	conn, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatalf("Failed to get connection: %v", err)
	}

	// Use the connection
	if conn.Conn() == nil {
		t.Fatal("Got nil connection")
	}

	// Return to pool
	if err := conn.Close(); err != nil {
		t.Fatalf("Failed to close connection: %v", err)
	}

	// Get again - should reuse
	conn2, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatalf("Failed to get second connection: %v", err)
	}

	stats := pool.Stats()
	if stats.Reused < 1 {
		t.Errorf("Expected reused connections, got stats: %+v", stats)
	}

	conn2.Close()
}

// TestPoolConcurrency tests concurrent get/put operations
func TestPoolConcurrency(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 10
	config.MaxActivePerHost = 50
	pool := New(config)
	defer pool.Close()

	const concurrency = 100
	const operations = 100

	var wg sync.WaitGroup
	wg.Add(concurrency)

	for i := 0; i < concurrency; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < operations; j++ {
				conn, err := pool.Get(context.Background(), addr)
				if err != nil {
					t.Errorf("goroutine %d: failed to get connection: %v", id, err)
					return
				}
				// Simulate some work
				time.Sleep(time.Millisecond)
				conn.Close()
			}
		}(i)
	}

	wg.Wait()

	stats := pool.Stats()
	t.Logf("Final stats: %+v", stats)

	if stats.Created == 0 {
		t.Error("No connections were created")
	}
	if stats.Reused == 0 {
		t.Error("No connections were reused")
	}
}

// TestPoolMaxActive tests max active connection limiting
func TestPoolMaxActive(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	config.MaxActivePerHost = 10
	config.WaitTimeout = 100 * time.Millisecond
	pool := New(config)
	defer pool.Close()

	// Get max active connections
	conns := make([]*Connection, 10)
	for i := 0; i < 10; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatalf("Failed to get connection %d: %v", i, err)
		}
		conns[i] = conn
	}

	// Try to get one more - should timeout
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err := pool.Get(ctx, addr)
	if err == nil {
		t.Error("Expected error when exceeding max active, got nil")
	}

	// Return one connection
	conns[0].Close()

	// Now should be able to get a connection
	conn, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatalf("Failed to get connection after returning one: %v", err)
	}
	conn.Close()

	// Close remaining connections
	for i := 1; i < 10; i++ {
		conns[i].Close()
	}
}

// TestConnectionReuse verifies connections are actually reused
func TestConnectionReuse(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	pool := New(config)
	defer pool.Close()

	// Get and return a connection
	conn1, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatalf("Failed to get first connection: %v", err)
	}
	conn1.Close()

	// Get again
	conn2, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatalf("Failed to get second connection: %v", err)
	}

	// Check stats
	stats := pool.Stats()
	if stats.Reused < 1 {
		t.Errorf("Expected at least 1 reused connection, got %d", stats.Reused)
	}

	conn2.Close()
}

// TestConnectionExpiration tests idle and max lifetime expiration
func TestConnectionExpiration(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	config.IdleTimeout = 100 * time.Millisecond
	config.MaxLifetime = 200 * time.Millisecond
	pool := New(config)
	defer pool.Close()

	// Get and return connection
	conn1, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatal(err)
	}
	conn1.Close()

	// Wait for idle timeout
	time.Sleep(150 * time.Millisecond)

	// Get new connection - old one should be expired
	conn2, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatal(err)
	}

	stats := pool.Stats()
	if stats.Closed == 0 {
		t.Error("Expected expired connection to be closed")
	}

	conn2.Close()
}

// TestHealthCheck tests background health checking
func TestHealthCheck(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	config.HealthCheckInterval = 50 * time.Millisecond
	pool := New(config)
	defer pool.Close()

	// Create some connections
	conns := make([]*Connection, 3)
	for i := 0; i < 3; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
	}

	// Close one connection's underlying socket (simulate network failure)
	conns[0].Conn().Close()
	conns[0].MarkUnusable()

	// Return all to pool
	for _, conn := range conns {
		conn.Close()
	}

	// Wait for health check
	time.Sleep(100 * time.Millisecond)

	// Get connections again
	for i := 0; i < 2; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatalf("Failed to get connection: %v", err)
		}
		conn.Close()
	}
}

// TestPoolClose tests proper cleanup on close
func TestPoolClose(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	pool := New(config)

	// Create some connections
	for i := 0; i < 5; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}

	// Close pool
	if err := pool.Close(); err != nil {
		t.Fatalf("Failed to close pool: %v", err)
	}

	// Try to get connection from closed pool
	_, err := pool.Get(context.Background(), addr)
	if err == nil {
		t.Error("Expected error when getting from closed pool")
	}

	stats := pool.Stats()
	t.Logf("Final stats after close: %+v", stats)
}

// TestMultipleHosts tests pool with multiple hosts
func TestMultipleHosts(t *testing.T) {
	// Start multiple test servers
	listener1, addr1 := startTestServer(t)
	defer listener1.Close()
	listener2, addr2 := startTestServer(t)
	defer listener2.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	pool := New(config)
	defer pool.Close()

	// Get connections to different hosts
	conn1, err := pool.Get(context.Background(), addr1)
	if err != nil {
		t.Fatal(err)
	}
	conn2, err := pool.Get(context.Background(), addr2)
	if err != nil {
		t.Fatal(err)
	}

	// Verify we have pools for both hosts
	if pool.Len() != 2 {
		t.Errorf("Expected 2 host pools, got %d", pool.Len())
	}

	conn1.Close()
	conn2.Close()

	// Check individual host stats
	stats1 := pool.HostStats(addr1)
	stats2 := pool.HostStats(addr2)

	if stats1 == nil || stats2 == nil {
		t.Error("Failed to get host stats")
	}
}

// TestRemoveHost tests removing a host from the pool
func TestRemoveHost(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	pool := New(config)
	defer pool.Close()

	// Create connections
	for i := 0; i < 3; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}

	// Remove host
	pool.RemoveHost(addr)

	// Verify host removed
	if pool.Len() != 0 {
		t.Errorf("Expected 0 hosts after removal, got %d", pool.Len())
	}

	// Getting new connection should create new pool
	conn, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}

// TestConnectionMarkUnusable tests marking connections as unusable
func TestConnectionMarkUnusable(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	pool := New(config)
	defer pool.Close()

	conn, err := pool.Get(context.Background(), addr)
	if err != nil {
		t.Fatal(err)
	}

	// Mark as unusable
	conn.MarkUnusable()

	// Return to pool - should be closed, not pooled
	conn.Close()

	stats := pool.Stats()
	if stats.Closed == 0 {
		t.Error("Expected marked connection to be closed")
	}
}

// TestPoolStats tests statistics collection
func TestPoolStats(t *testing.T) {
	listener, addr := startTestServer(t)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 5
	pool := New(config)
	defer pool.Close()

	// Perform various operations
	conns := make([]*Connection, 10)
	for i := 0; i < 10; i++ {
		conn, err := pool.Get(context.Background(), addr)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
	}

	// Return half
	for i := 0; i < 5; i++ {
		conns[i].Close()
	}

	stats := pool.Stats()
	t.Logf("Stats: %+v", stats)

	if stats.Active != 5 {
		t.Errorf("Expected 5 active connections, got %d", stats.Active)
	}
	if stats.Created < 10 {
		t.Errorf("Expected at least 10 created connections, got %d", stats.Created)
	}

	// Return remaining
	for i := 5; i < 10; i++ {
		conns[i].Close()
	}
}

// BenchmarkPoolGet benchmarks getting and returning connections
func BenchmarkPoolGet(b *testing.B) {
	listener, addr := startTestServer(b)
	defer listener.Close()

	config := DefaultConfig()
	config.MaxIdlePerHost = 50
	pool := New(config)
	defer pool.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, err := pool.Get(context.Background(), addr)
			if err != nil {
				b.Fatal(err)
			}
			conn.Close()
		}
	})
}

// BenchmarkPoolVsNonPooled compares pooled vs non-pooled connections
func BenchmarkPoolVsNonPooled(b *testing.B) {
	listener, addr := startTestServer(b)
	defer listener.Close()

	b.Run("Pooled", func(b *testing.B) {
		config := DefaultConfig()
		config.MaxIdlePerHost = 50
		pool := New(config)
		defer pool.Close()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			conn, err := pool.Get(context.Background(), addr)
			if err != nil {
				b.Fatal(err)
			}
			conn.Close()
		}
	})

	b.Run("NonPooled", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				b.Fatal(err)
			}
			conn.Close()
		}
	})
}

// Helper: startTestServer starts a simple TCP echo server for testing
func startTestServer(t testing.TB) (net.Listener, string) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start test server: %v", err)
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				// Simple echo server
				buf := make([]byte, 1024)
				for {
					n, err := c.Read(buf)
					if err != nil {
						c.Close()
						return
					}
					c.Write(buf[:n])
				}
			}(conn)
		}
	}()

	return listener, listener.Addr().String()
}
