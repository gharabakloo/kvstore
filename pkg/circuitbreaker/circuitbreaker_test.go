package circuitbreaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errTest = errors.New("test error")

// TestCircuitBreakerStates tests state transitions
func TestCircuitBreakerStates(t *testing.T) {
	config := Config{
		MaxRequests:      2,
		Interval:         time.Second,
		Timeout:          time.Second,
		FailureThreshold: 3,
		SuccessThreshold: 2,
	}

	cb := NewCircuitBreaker("test", config)

	// Initial state should be closed
	if cb.State() != StateClosed {
		t.Errorf("Expected initial state CLOSED, got %v", cb.State())
	}

	// Test transition to OPEN after failures
	for i := 0; i < 3; i++ {
		err := cb.Call(func() error {
			return errTest
		})
		if err != errTest {
			t.Errorf("Expected test error, got %v", err)
		}
	}

	if cb.State() != StateOpen {
		t.Errorf("Expected state OPEN after failures, got %v", cb.State())
	}

	// Should reject requests in OPEN state
	err := cb.Call(func() error {
		return nil
	})
	if err != ErrCircuitOpen {
		t.Errorf("Expected ErrCircuitOpen, got %v", err)
	}

	// Wait for timeout to transition to HALF_OPEN
	time.Sleep(config.Timeout + 100*time.Millisecond)

	if cb.State() != StateHalfOpen {
		t.Errorf("Expected state HALF_OPEN after timeout, got %v", cb.State())
	}

	// Test transition to CLOSED after successes in HALF_OPEN
	for i := 0; i < 2; i++ {
		err := cb.Call(func() error {
			return nil
		})
		if err != nil {
			t.Errorf("Expected success, got error %v", err)
		}
	}

	if cb.State() != StateClosed {
		t.Errorf("Expected state CLOSED after successes, got %v", cb.State())
	}
}

// TestHalfOpenToOpen tests that failure in half-open immediately opens circuit
func TestHalfOpenToOpen(t *testing.T) {
	config := Config{
		MaxRequests:      2,
		Timeout:          100 * time.Millisecond,
		FailureThreshold: 2,
		SuccessThreshold: 2,
	}

	cb := NewCircuitBreaker("test", config)

	// Trigger OPEN
	for i := 0; i < 2; i++ {
		cb.Call(func() error { return errTest })
	}

	if cb.State() != StateOpen {
		t.Fatalf("Expected OPEN, got %v", cb.State())
	}

	// Wait for half-open
	time.Sleep(config.Timeout + 50*time.Millisecond)

	if cb.State() != StateHalfOpen {
		t.Fatalf("Expected HALF_OPEN, got %v", cb.State())
	}

	// One failure should immediately open circuit
	cb.Call(func() error { return errTest })

	if cb.State() != StateOpen {
		t.Errorf("Expected OPEN after failure in HALF_OPEN, got %v", cb.State())
	}
}

// TestMaxRequestsInHalfOpen tests request limiting in half-open state
func TestMaxRequestsInHalfOpen(t *testing.T) {
	config := Config{
		MaxRequests:      2,
		Timeout:          100 * time.Millisecond,
		FailureThreshold: 2,
		SuccessThreshold: 5, // Higher than MaxRequests to prevent early closure
	}

	cb := NewCircuitBreaker("test", config)

	// Open circuit
	for i := 0; i < 2; i++ {
		cb.Call(func() error { return errTest })
	}

	// Wait for half-open
	time.Sleep(config.Timeout + 50*time.Millisecond)

	// Should allow MaxRequests
	successCount := 0
	for i := 0; i < 5; i++ {
		err := cb.Call(func() error { return nil })
		if err == nil {
			successCount++
		} else if err != ErrTooManyRequests {
			t.Errorf("Expected ErrTooManyRequests, got %v", err)
		}
	}

	if successCount != int(config.MaxRequests) {
		t.Errorf("Expected %d successful requests, got %d", config.MaxRequests, successCount)
	}
}

// TestStateChangeCallback tests the OnStateChange callback
func TestStateChangeCallback(t *testing.T) {
	var transitions []string
	var mu sync.Mutex

	config := Config{
		MaxRequests:      10, // Allow requests in half-open state
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          50 * time.Millisecond,
		OnStateChange: func(from, to State) {
			mu.Lock()
			defer mu.Unlock()
			transitions = append(transitions, fmt.Sprintf("%v->%v", from, to))
		},
	}

	cb := NewCircuitBreaker("test", config)

	// CLOSED -> OPEN
	for i := 0; i < 2; i++ {
		cb.Call(func() error { return errTest })
	}

	// OPEN -> HALF_OPEN
	time.Sleep(config.Timeout + 20*time.Millisecond)

	err := cb.Call(func() error { return nil })
	if err != nil {
		t.Errorf("First success call failed: %v", err)
	}
	stats1 := cb.Stats()
	t.Logf("After first success: State=%v, ConsecutiveSuccesses=%d", stats1.State, stats1.ConsecutiveSuccesses)

	// HALF_OPEN -> CLOSED
	err = cb.Call(func() error { return nil })
	if err != nil {
		t.Errorf("Second success call failed: %v", err)
	}
	stats2 := cb.Stats()
	t.Logf("After second success: State=%v, ConsecutiveSuccesses=%d", stats2.State, stats2.ConsecutiveSuccesses)

	// Wait for callbacks to complete and verify final state
	time.Sleep(100 * time.Millisecond)

	// Verify circuit is actually closed
	if cb.State() != StateClosed {
		t.Errorf("Expected final state CLOSED, got %v", cb.State())
	}

	mu.Lock()
	defer mu.Unlock()

	expected := []string{
		"CLOSED->OPEN",
		"OPEN->HALF_OPEN",
		"HALF_OPEN->CLOSED",
	}

	if len(transitions) != len(expected) {
		t.Errorf("Expected %d transitions, got %d: %v", len(expected), len(transitions), transitions)
		return
	}

	for i, exp := range expected {
		if transitions[i] != exp {
			t.Errorf("Transition %d: expected %s, got %s", i, exp, transitions[i])
		}
	}
}

// TestCircuitBreakerConcurrency tests thread safety
func TestCircuitBreakerConcurrency(t *testing.T) {
	config := Config{
		MaxRequests:      10,
		FailureThreshold: 5,
		SuccessThreshold: 5,
		Timeout:          100 * time.Millisecond,
	}

	cb := NewCircuitBreaker("test", config)

	var successCount atomic.Int32
	var failureCount atomic.Int32
	var wg sync.WaitGroup

	// Run concurrent requests
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()

			err := cb.Call(func() error {
				time.Sleep(time.Millisecond)
				if n%2 == 0 {
					return nil
				}
				return errTest
			})

			if err == nil || err == errTest {
				if err == nil {
					successCount.Add(1)
				} else {
					failureCount.Add(1)
				}
			}
		}(i)
	}

	wg.Wait()

	stats := cb.Stats()
	t.Logf("Final state: %v, Successes: %d, Failures: %d",
		stats.State, successCount.Load(), failureCount.Load())

	// Just verify no panics occurred
	if successCount.Load()+failureCount.Load() == 0 {
		t.Error("No requests completed successfully")
	}
}

// TestReset tests circuit breaker reset
func TestReset(t *testing.T) {
	config := Config{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          time.Hour, // Prevent auto-transition to half-open
	}

	cb := NewCircuitBreaker("test", config)

	// Open circuit
	for i := 0; i < 2; i++ {
		cb.Call(func() error { return errTest })
	}

	if cb.State() != StateOpen {
		t.Fatalf("Expected OPEN, got %v", cb.State())
	}

	stats := cb.Stats()
	if stats.TotalFailures == 0 {
		t.Error("Expected failures recorded")
	}

	// Reset
	cb.Reset()

	if cb.State() != StateClosed {
		t.Errorf("Expected CLOSED after reset, got %v", cb.State())
	}

	stats = cb.Stats()
	if stats.TotalFailures != 0 || stats.TotalSuccesses != 0 {
		t.Error("Expected counts cleared after reset")
	}
}

// TestContextCancellation tests context cancellation
func TestContextCancellation(t *testing.T) {
	config := DefaultConfig()
	cb := NewCircuitBreaker("test", config)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := cb.Execute(ctx, func() error {
		return nil
	})

	if err != context.Canceled {
		t.Errorf("Expected context.Canceled, got %v", err)
	}
}

// TestIntervalExpiry tests failure window expiry
func TestIntervalExpiry(t *testing.T) {
	config := Config{
		Interval:         100 * time.Millisecond,
		FailureThreshold: 3,
		Timeout:          time.Hour, // Prevent auto-transition to half-open
	}

	cb := NewCircuitBreaker("test", config)

	// Two failures (not enough to open)
	for i := 0; i < 2; i++ {
		cb.Call(func() error { return errTest })
	}

	if cb.State() != StateClosed {
		t.Errorf("Expected CLOSED, got %v", cb.State())
	}

	stats := cb.Stats()
	if stats.ConsecutiveFailures != 2 {
		t.Errorf("Expected 2 consecutive failures, got %d", stats.ConsecutiveFailures)
	}

	// Wait for interval to expire
	time.Sleep(config.Interval + 50*time.Millisecond)

	// Next failure should reset counter
	cb.Call(func() error { return errTest })

	stats = cb.Stats()
	if stats.ConsecutiveFailures != 1 {
		t.Errorf("Expected 1 consecutive failure after expiry, got %d", stats.ConsecutiveFailures)
	}

	if cb.State() != StateClosed {
		t.Errorf("Expected still CLOSED, got %v", cb.State())
	}
}

// TestStats tests statistics collection
func TestStats(t *testing.T) {
	config := Config{
		FailureThreshold: 3,
		SuccessThreshold: 2,
	}

	cb := NewCircuitBreaker("test-node", config)

	// Success
	cb.Call(func() error { return nil })

	// Failure
	cb.Call(func() error { return errTest })

	// Success
	cb.Call(func() error { return nil })

	stats := cb.Stats()

	if stats.Name != "test-node" {
		t.Errorf("Expected name 'test-node', got %s", stats.Name)
	}

	if stats.TotalSuccesses != 2 {
		t.Errorf("Expected 2 successes, got %d", stats.TotalSuccesses)
	}

	if stats.TotalFailures != 1 {
		t.Errorf("Expected 1 failure, got %d", stats.TotalFailures)
	}

	if stats.ConsecutiveSuccesses != 1 {
		t.Errorf("Expected 1 consecutive success, got %d", stats.ConsecutiveSuccesses)
	}

	if stats.LastFailure.IsZero() {
		t.Error("Expected LastFailure to be set")
	}
}

// TestManager tests circuit breaker manager
func TestManager(t *testing.T) {
	config := DefaultConfig()
	manager := NewManager(config)

	// Get breaker for node1
	cb1 := manager.GetBreaker("node1")
	if cb1 == nil {
		t.Fatal("Expected breaker for node1")
	}

	if cb1.Name() != "node1" {
		t.Errorf("Expected name 'node1', got %s", cb1.Name())
	}

	// Get same breaker again
	cb1Again := manager.GetBreaker("node1")
	if cb1 != cb1Again {
		t.Error("Expected same breaker instance")
	}

	// Get breaker for node2
	cb2 := manager.GetBreaker("node2")
	if cb2 == nil {
		t.Fatal("Expected breaker for node2")
	}

	if cb1 == cb2 {
		t.Error("Expected different breaker instances")
	}

	// Test AllBreakers
	breakers := manager.AllBreakers()
	if len(breakers) != 2 {
		t.Errorf("Expected 2 breakers, got %d", len(breakers))
	}

	// Test manager stats
	stats := manager.Stats()
	if stats.TotalBreakers != 2 {
		t.Errorf("Expected 2 total breakers, got %d", stats.TotalBreakers)
	}

	if stats.Closed != 2 {
		t.Errorf("Expected 2 closed breakers, got %d", stats.Closed)
	}
}

// TestManagerReset tests resetting all breakers
func TestManagerReset(t *testing.T) {
	config := Config{
		FailureThreshold: 2,
		Timeout:          time.Hour, // Prevent auto-transition to half-open
	}
	manager := NewManager(config)

	// Open circuit for node1
	cb1 := manager.GetBreaker("node1")
	for i := 0; i < 2; i++ {
		cb1.Call(func() error { return errTest })
	}

	if cb1.State() != StateOpen {
		t.Fatalf("Expected OPEN, got %v", cb1.State())
	}

	// Reset all
	manager.Reset()

	if cb1.State() != StateClosed {
		t.Errorf("Expected CLOSED after reset, got %v", cb1.State())
	}
}

// TestManagerConcurrency tests concurrent access to manager
func TestManagerConcurrency(t *testing.T) {
	config := DefaultConfig()
	manager := NewManager(config)

	var wg sync.WaitGroup
	nodeCount := 10
	requestsPerNode := 100

	for i := 0; i < nodeCount; i++ {
		wg.Add(1)
		go func(nodeID string) {
			defer wg.Done()

			for j := 0; j < requestsPerNode; j++ {
				cb := manager.GetBreaker(nodeID)
				cb.Call(func() error {
					if j%2 == 0 {
						return nil
					}
					return errTest
				})
			}
		}(fmt.Sprintf("node%d", i))
	}

	wg.Wait()

	stats := manager.Stats()
	if stats.TotalBreakers != nodeCount {
		t.Errorf("Expected %d breakers, got %d", nodeCount, stats.TotalBreakers)
	}

	t.Logf("Final stats: %d breakers, %d closed, %d open, %d half-open",
		stats.TotalBreakers, stats.Closed, stats.Open, stats.HalfOpen)
}

// BenchmarkCircuitBreakerClosed benchmarks circuit breaker in closed state
func BenchmarkCircuitBreakerClosed(b *testing.B) {
	config := DefaultConfig()
	cb := NewCircuitBreaker("test", config)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cb.Call(func() error {
			return nil
		})
	}
}

// BenchmarkCircuitBreakerOpen benchmarks circuit breaker in open state
func BenchmarkCircuitBreakerOpen(b *testing.B) {
	config := Config{
		FailureThreshold: 1,
	}
	cb := NewCircuitBreaker("test", config)

	// Open circuit
	cb.Call(func() error { return errTest })

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cb.Call(func() error {
			return nil
		})
	}
}

// BenchmarkManager benchmarks manager operations
func BenchmarkManager(b *testing.B) {
	config := DefaultConfig()
	manager := NewManager(config)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		nodeID := fmt.Sprintf("node%d", i%10)
		cb := manager.GetBreaker(nodeID)
		cb.Call(func() error {
			return nil
		})
	}
}
