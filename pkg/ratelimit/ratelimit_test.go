package ratelimit

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestRateLimiter_Allow(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		RatePerSecond: 10,
		BurstSize:     5,
	})

	// Should allow burst
	for i := 0; i < 5; i++ {
		if !rl.Allow() {
			t.Errorf("Expected Allow() to return true for request %d", i)
		}
	}

	// Should deny after burst exhausted
	if rl.Allow() {
		t.Error("Expected Allow() to return false after burst exhausted")
	}

	// Wait for tokens to refill
	time.Sleep(200 * time.Millisecond) // 2 tokens should refill at 10/sec

	if !rl.Allow() {
		t.Error("Expected Allow() to return true after token refill")
	}
}

func TestRateLimiter_Wait(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		RatePerSecond: 100,
		BurstSize:     1,
	})

	// Exhaust burst
	rl.Allow()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := rl.Wait(ctx)
	elapsed := time.Since(start)

	if err != nil {
		t.Errorf("Expected Wait() to succeed, got error: %v", err)
	}

	// Should have waited approximately 10ms (1/100 second)
	if elapsed < 5*time.Millisecond {
		t.Errorf("Expected Wait() to block, but elapsed only %v", elapsed)
	}
}

func TestRateLimiter_WaitCancelled(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		RatePerSecond: 1, // Very slow
		BurstSize:     1,
	})

	// Exhaust burst
	rl.Allow()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := rl.Wait(ctx)
	if err == nil {
		t.Error("Expected Wait() to return error when context cancelled")
	}
}

func TestBandwidthLimiter(t *testing.T) {
	bl := NewBandwidthLimiter(BandwidthLimiterConfig{
		BytesPerSecond: 1000,
		BurstBytes:     500,
	})

	ctx := context.Background()

	// Should allow initial burst
	start := time.Now()
	err := bl.WaitForBytes(ctx, 500)
	elapsed := time.Since(start)

	if err != nil {
		t.Errorf("Expected WaitForBytes to succeed: %v", err)
	}
	if elapsed > 50*time.Millisecond {
		t.Errorf("Initial burst should be instant, took %v", elapsed)
	}

	// Next request should wait
	start = time.Now()
	err = bl.WaitForBytes(ctx, 100)
	elapsed = time.Since(start)

	if err != nil {
		t.Errorf("Expected WaitForBytes to succeed: %v", err)
	}
	if elapsed < 50*time.Millisecond {
		t.Errorf("Expected wait, but elapsed only %v", elapsed)
	}
}

func TestConcurrencyLimiter(t *testing.T) {
	cl := NewConcurrencyLimiter(2)

	// Should allow up to max concurrent
	if !cl.TryAcquire() {
		t.Error("First TryAcquire should succeed")
	}
	if !cl.TryAcquire() {
		t.Error("Second TryAcquire should succeed")
	}
	if cl.TryAcquire() {
		t.Error("Third TryAcquire should fail")
	}

	// After release, should allow again
	cl.Release()
	if !cl.TryAcquire() {
		t.Error("TryAcquire after release should succeed")
	}
}

func TestConcurrencyLimiter_Acquire(t *testing.T) {
	cl := NewConcurrencyLimiter(1)

	ctx := context.Background()
	if err := cl.Acquire(ctx); err != nil {
		t.Errorf("Acquire should succeed: %v", err)
	}

	// Second acquire should block
	ctx2, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := cl.Acquire(ctx2)
	if err == nil {
		t.Error("Second Acquire should time out")
	}

	// Release and acquire again
	cl.Release()
	ctx3 := context.Background()
	if err := cl.Acquire(ctx3); err != nil {
		t.Errorf("Acquire after release should succeed: %v", err)
	}
	cl.Release()
}

func TestAntiEntropyRateLimiter(t *testing.T) {
	cfg := DefaultAntiEntropyRateLimiterConfig()
	cfg.BucketsPerSecond = 100
	cfg.EntriesPerSecond = 1000
	cfg.BytesPerSecond = 1024 * 1024
	cfg.MaxConcurrentSyncs = 2

	rl := NewAntiEntropyRateLimiter(cfg)

	ctx := context.Background()

	// Test bucket limiting
	if err := rl.WaitForBucket(ctx); err != nil {
		t.Errorf("WaitForBucket should succeed: %v", err)
	}

	// Test entry limiting
	if err := rl.WaitForEntries(ctx, 100); err != nil {
		t.Errorf("WaitForEntries should succeed: %v", err)
	}

	// Test bandwidth limiting
	if err := rl.WaitForBytes(ctx, 10000); err != nil {
		t.Errorf("WaitForBytes should succeed: %v", err)
	}

	// Test sync limiting
	if err := rl.AcquireSync(ctx); err != nil {
		t.Errorf("AcquireSync should succeed: %v", err)
	}
	rl.ReleaseSync()
}

func TestAntiEntropyRateLimiter_Disabled(t *testing.T) {
	cfg := DefaultAntiEntropyRateLimiterConfig()
	cfg.Enabled = false

	rl := NewAntiEntropyRateLimiter(cfg)

	ctx := context.Background()

	// All operations should pass immediately when disabled
	if err := rl.WaitForBucket(ctx); err != nil {
		t.Errorf("WaitForBucket should succeed when disabled: %v", err)
	}
	if err := rl.WaitForEntries(ctx, 100); err != nil {
		t.Errorf("WaitForEntries should succeed when disabled: %v", err)
	}
	if err := rl.WaitForBytes(ctx, 10000); err != nil {
		t.Errorf("WaitForBytes should succeed when disabled: %v", err)
	}
	if !rl.TryAcquireSync() {
		t.Error("TryAcquireSync should succeed when disabled")
	}
}

func TestAntiEntropyRateLimiter_Stats(t *testing.T) {
	cfg := DefaultAntiEntropyRateLimiterConfig()
	rl := NewAntiEntropyRateLimiter(cfg)

	ctx := context.Background()
	rl.WaitForBucket(ctx)
	rl.WaitForEntries(ctx, 10)

	stats := rl.Stats()
	if !stats.Enabled {
		t.Error("Expected enabled=true")
	}
	if stats.Bucket.TotalAllowed == 0 {
		t.Error("Expected bucket stats to show allowed operations")
	}
	if stats.Entry.TotalAllowed < 10 {
		t.Errorf("Expected entry stats to show at least 10 allowed, got %d", stats.Entry.TotalAllowed)
	}
}

func TestRateLimiter_Concurrent(t *testing.T) {
	rl := NewRateLimiter(RateLimiterConfig{
		RatePerSecond: 1000,
		BurstSize:     100,
	})

	var wg sync.WaitGroup
	var allowed, denied int64
	var mu sync.Mutex

	// Run concurrent requests
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if rl.Allow() {
					mu.Lock()
					allowed++
					mu.Unlock()
				} else {
					mu.Lock()
					denied++
					mu.Unlock()
				}
			}
		}()
	}

	wg.Wait()

	t.Logf("Allowed: %d, Denied: %d", allowed, denied)

	// Should have allowed at least the burst size
	if allowed < 100 {
		t.Errorf("Expected at least 100 allowed, got %d", allowed)
	}
}

func TestUpdateConfig(t *testing.T) {
	cfg := DefaultAntiEntropyRateLimiterConfig()
	rl := NewAntiEntropyRateLimiter(cfg)

	// Update configuration
	newCfg := cfg
	newCfg.BucketsPerSecond = 50
	newCfg.EntriesPerSecond = 500
	rl.UpdateConfig(newCfg)

	stats := rl.Stats()
	if stats.Bucket.RatePerSecond != 50 {
		t.Errorf("Expected bucket rate 50, got %v", stats.Bucket.RatePerSecond)
	}
	if stats.Entry.RatePerSecond != 500 {
		t.Errorf("Expected entry rate 500, got %v", stats.Entry.RatePerSecond)
	}
}
