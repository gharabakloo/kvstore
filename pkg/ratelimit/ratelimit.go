// Package ratelimit provides rate limiting for anti-entropy and other background operations.
package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// RateLimiter controls the rate of operations using a token bucket algorithm.
type RateLimiter struct {
	// Configuration
	ratePerSecond float64
	burstSize     int

	// Token bucket state
	tokens     float64
	lastRefill time.Time
	mu         sync.Mutex

	// Stats
	allowed atomic.Int64
	denied  atomic.Int64
	waited  atomic.Int64
}

// RateLimiterConfig configures a rate limiter.
type RateLimiterConfig struct {
	RatePerSecond float64 // Operations per second
	BurstSize     int     // Maximum burst capacity
}

// NewRateLimiter creates a new rate limiter.
func NewRateLimiter(cfg RateLimiterConfig) *RateLimiter {
	if cfg.RatePerSecond <= 0 {
		cfg.RatePerSecond = 100
	}
	if cfg.BurstSize <= 0 {
		cfg.BurstSize = int(cfg.RatePerSecond)
	}

	return &RateLimiter{
		ratePerSecond: cfg.RatePerSecond,
		burstSize:     cfg.BurstSize,
		tokens:        float64(cfg.BurstSize),
		lastRefill:    time.Now(),
	}
}

// Allow checks if an operation is allowed without blocking.
func (r *RateLimiter) Allow() bool {
	return r.AllowN(1)
}

// AllowN checks if n operations are allowed without blocking.
func (r *RateLimiter) AllowN(n int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.refillTokens()

	if r.tokens >= float64(n) {
		r.tokens -= float64(n)
		r.allowed.Add(int64(n))
		return true
	}

	r.denied.Add(int64(n))
	return false
}

// Wait blocks until an operation is allowed or context is cancelled.
func (r *RateLimiter) Wait(ctx context.Context) error {
	return r.WaitN(ctx, 1)
}

// WaitN blocks until n operations are allowed or context is cancelled.
func (r *RateLimiter) WaitN(ctx context.Context, n int) error {
	// Try non-blocking first
	if r.AllowN(n) {
		return nil
	}

	// Calculate wait time
	r.mu.Lock()
	r.refillTokens()
	needed := float64(n) - r.tokens
	if needed < 0 {
		needed = 0
	}
	waitDuration := time.Duration(needed / r.ratePerSecond * float64(time.Second))
	r.mu.Unlock()

	if waitDuration <= 0 {
		r.waited.Add(1)
		return r.WaitN(ctx, n)
	}

	// Wait with context
	timer := time.NewTimer(waitDuration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		r.waited.Add(1)
		return r.WaitN(ctx, n)
	}
}

// refillTokens adds tokens based on elapsed time.
// Must be called with mutex held.
func (r *RateLimiter) refillTokens() {
	now := time.Now()
	elapsed := now.Sub(r.lastRefill).Seconds()
	r.lastRefill = now

	r.tokens += elapsed * r.ratePerSecond
	if r.tokens > float64(r.burstSize) {
		r.tokens = float64(r.burstSize)
	}
}

// SetRate updates the rate limit dynamically.
func (r *RateLimiter) SetRate(ratePerSecond float64) {
	r.mu.Lock()
	oldRate := r.ratePerSecond
	r.ratePerSecond = ratePerSecond
	r.mu.Unlock()
	if oldRate != ratePerSecond {
		log.Debug("[RATELIMIT] Rate updated: %.1f -> %.1f ops/sec", oldRate, ratePerSecond)
	}
}

// SetBurst updates the burst size dynamically.
func (r *RateLimiter) SetBurst(burstSize int) {
	r.mu.Lock()
	oldBurst := r.burstSize
	r.burstSize = burstSize
	r.mu.Unlock()
	if oldBurst != burstSize {
		log.Debug("[RATELIMIT] Burst updated: %d -> %d", oldBurst, burstSize)
	}
}

// Stats returns rate limiter statistics.
type RateLimiterStats struct {
	RatePerSecond float64 `json:"rate_per_second"`
	BurstSize     int     `json:"burst_size"`
	CurrentTokens float64 `json:"current_tokens"`
	TotalAllowed  int64   `json:"total_allowed"`
	TotalDenied   int64   `json:"total_denied"`
	TotalWaited   int64   `json:"total_waited"`
	EffectiveRate float64 `json:"effective_rate"` // Actual rate based on recent activity
}

func (r *RateLimiter) Stats() RateLimiterStats {
	r.mu.Lock()
	r.refillTokens()
	tokens := r.tokens
	r.mu.Unlock()

	allowed := r.allowed.Load()
	denied := r.denied.Load()

	effectiveRate := float64(0)
	total := allowed + denied
	if total > 0 {
		effectiveRate = float64(allowed) / float64(total) * r.ratePerSecond
	}

	return RateLimiterStats{
		RatePerSecond: r.ratePerSecond,
		BurstSize:     r.burstSize,
		CurrentTokens: tokens,
		TotalAllowed:  allowed,
		TotalDenied:   denied,
		TotalWaited:   r.waited.Load(),
		EffectiveRate: effectiveRate,
	}
}

// BandwidthLimiter limits data transfer rate.
type BandwidthLimiter struct {
	bytesPerSecond int64
	burstBytes     int64

	// Token bucket for bytes
	tokens     int64
	lastRefill time.Time
	mu         sync.Mutex

	// Stats
	bytesTransferred atomic.Int64
	waitTime         atomic.Int64 // Nanoseconds spent waiting
}

// BandwidthLimiterConfig configures a bandwidth limiter.
type BandwidthLimiterConfig struct {
	BytesPerSecond int64 // Maximum bytes per second (0 = unlimited)
	BurstBytes     int64 // Maximum burst capacity in bytes
}

// NewBandwidthLimiter creates a new bandwidth limiter.
func NewBandwidthLimiter(cfg BandwidthLimiterConfig) *BandwidthLimiter {
	if cfg.BytesPerSecond <= 0 {
		cfg.BytesPerSecond = 10 * 1024 * 1024 // 10 MB/s default
	}
	if cfg.BurstBytes <= 0 {
		cfg.BurstBytes = cfg.BytesPerSecond // 1 second burst
	}

	return &BandwidthLimiter{
		bytesPerSecond: cfg.BytesPerSecond,
		burstBytes:     cfg.BurstBytes,
		tokens:         cfg.BurstBytes,
		lastRefill:     time.Now(),
	}
}

// WaitForBytes blocks until the specified bytes can be transferred.
func (b *BandwidthLimiter) WaitForBytes(ctx context.Context, bytes int64) error {
	if b.bytesPerSecond <= 0 {
		return nil // Unlimited
	}

	start := time.Now()

	for bytes > 0 {
		b.mu.Lock()
		b.refillTokens()

		// Take as many bytes as available
		take := bytes
		if take > b.tokens {
			take = b.tokens
		}
		b.tokens -= take
		bytes -= take
		b.bytesTransferred.Add(take)

		if bytes <= 0 {
			b.mu.Unlock()
			break
		}

		// Calculate wait time for remaining bytes
		waitDuration := time.Duration(float64(bytes) / float64(b.bytesPerSecond) * float64(time.Second))
		b.mu.Unlock()

		// Wait
		timer := time.NewTimer(waitDuration)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	b.waitTime.Add(int64(time.Since(start)))
	return nil
}

// refillTokens adds bytes based on elapsed time.
func (b *BandwidthLimiter) refillTokens() {
	now := time.Now()
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.lastRefill = now

	b.tokens += int64(elapsed * float64(b.bytesPerSecond))
	if b.tokens > b.burstBytes {
		b.tokens = b.burstBytes
	}
}

// SetRate updates the bandwidth limit.
func (b *BandwidthLimiter) SetRate(bytesPerSecond int64) {
	b.mu.Lock()
	oldRate := b.bytesPerSecond
	b.bytesPerSecond = bytesPerSecond
	b.mu.Unlock()
	if oldRate != bytesPerSecond {
		log.Debug("[RATELIMIT] Bandwidth updated: %d -> %d bytes/sec", oldRate, bytesPerSecond)
	}
}

// Stats returns bandwidth limiter statistics.
type BandwidthLimiterStats struct {
	BytesPerSecond   int64   `json:"bytes_per_second"`
	BurstBytes       int64   `json:"burst_bytes"`
	BytesTransferred int64   `json:"bytes_transferred"`
	AverageWaitMs    float64 `json:"average_wait_ms"`
	CurrentTokens    int64   `json:"current_tokens"`
}

func (b *BandwidthLimiter) Stats() BandwidthLimiterStats {
	b.mu.Lock()
	b.refillTokens()
	tokens := b.tokens
	b.mu.Unlock()

	transferred := b.bytesTransferred.Load()
	waitNs := b.waitTime.Load()

	avgWait := float64(0)
	if transferred > 0 {
		avgWait = float64(waitNs) / float64(transferred) / 1e6 // Convert to ms per byte
	}

	return BandwidthLimiterStats{
		BytesPerSecond:   b.bytesPerSecond,
		BurstBytes:       b.burstBytes,
		BytesTransferred: transferred,
		AverageWaitMs:    avgWait,
		CurrentTokens:    tokens,
	}
}

// ConcurrencyLimiter limits concurrent operations.
type ConcurrencyLimiter struct {
	maxConcurrent int
	semaphore     chan struct{}

	// Stats
	active   atomic.Int32
	acquired atomic.Int64
	rejected atomic.Int64
}

// NewConcurrencyLimiter creates a new concurrency limiter.
func NewConcurrencyLimiter(maxConcurrent int) *ConcurrencyLimiter {
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}

	return &ConcurrencyLimiter{
		maxConcurrent: maxConcurrent,
		semaphore:     make(chan struct{}, maxConcurrent),
	}
}

// TryAcquire attempts to acquire a slot without blocking.
func (c *ConcurrencyLimiter) TryAcquire() bool {
	select {
	case c.semaphore <- struct{}{}:
		c.active.Add(1)
		c.acquired.Add(1)
		return true
	default:
		c.rejected.Add(1)
		return false
	}
}

// Acquire blocks until a slot is available or context is cancelled.
func (c *ConcurrencyLimiter) Acquire(ctx context.Context) error {
	select {
	case c.semaphore <- struct{}{}:
		c.active.Add(1)
		c.acquired.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release releases a slot.
func (c *ConcurrencyLimiter) Release() {
	c.active.Add(-1)
	<-c.semaphore
}

// Active returns the number of active operations.
func (c *ConcurrencyLimiter) Active() int32 {
	return c.active.Load()
}

// Stats returns concurrency limiter statistics.
type ConcurrencyLimiterStats struct {
	MaxConcurrent int   `json:"max_concurrent"`
	Active        int32 `json:"active"`
	TotalAcquired int64 `json:"total_acquired"`
	TotalRejected int64 `json:"total_rejected"`
}

func (c *ConcurrencyLimiter) Stats() ConcurrencyLimiterStats {
	return ConcurrencyLimiterStats{
		MaxConcurrent: c.maxConcurrent,
		Active:        c.active.Load(),
		TotalAcquired: c.acquired.Load(),
		TotalRejected: c.rejected.Load(),
	}
}

// AntiEntropyRateLimiter combines multiple limiters for anti-entropy.
type AntiEntropyRateLimiter struct {
	// Rate limiters
	BucketLimiter    *RateLimiter        // Limits buckets synced per second
	EntryLimiter     *RateLimiter        // Limits entries transferred per second
	BandwidthLimiter *BandwidthLimiter   // Limits bytes transferred per second
	SyncLimiter      *ConcurrencyLimiter // Limits concurrent sync operations

	// Configuration
	enabled atomic.Bool
}

// AntiEntropyRateLimiterConfig configures all anti-entropy rate limits.
type AntiEntropyRateLimiterConfig struct {
	Enabled bool

	// Bucket rate limiting
	BucketsPerSecond float64 // Max buckets to sync per second
	BucketBurst      int     // Max burst for bucket syncs

	// Entry rate limiting
	EntriesPerSecond float64 // Max entries to transfer per second
	EntryBurst       int     // Max burst for entries

	// Bandwidth limiting
	BytesPerSecond int64 // Max bytes per second
	BurstBytes     int64 // Max burst bytes

	// Concurrency limiting
	MaxConcurrentSyncs int // Max concurrent sync operations
}

// DefaultAntiEntropyRateLimiterConfig returns default configuration.
func DefaultAntiEntropyRateLimiterConfig() AntiEntropyRateLimiterConfig {
	return AntiEntropyRateLimiterConfig{
		Enabled:            true,
		BucketsPerSecond:   10,               // 10 buckets/sec
		BucketBurst:        20,               // Can burst up to 20
		EntriesPerSecond:   1000,             // 1000 entries/sec
		EntryBurst:         2000,             // Can burst up to 2000
		BytesPerSecond:     5 * 1024 * 1024,  // 5 MB/s
		BurstBytes:         10 * 1024 * 1024, // 10 MB burst
		MaxConcurrentSyncs: 2,                // Max 2 concurrent syncs
	}
}

// NewAntiEntropyRateLimiter creates a new anti-entropy rate limiter.
func NewAntiEntropyRateLimiter(cfg AntiEntropyRateLimiterConfig) *AntiEntropyRateLimiter {
	rl := &AntiEntropyRateLimiter{
		BucketLimiter: NewRateLimiter(RateLimiterConfig{
			RatePerSecond: cfg.BucketsPerSecond,
			BurstSize:     cfg.BucketBurst,
		}),
		EntryLimiter: NewRateLimiter(RateLimiterConfig{
			RatePerSecond: cfg.EntriesPerSecond,
			BurstSize:     cfg.EntryBurst,
		}),
		BandwidthLimiter: NewBandwidthLimiter(BandwidthLimiterConfig{
			BytesPerSecond: cfg.BytesPerSecond,
			BurstBytes:     cfg.BurstBytes,
		}),
		SyncLimiter: NewConcurrencyLimiter(cfg.MaxConcurrentSyncs),
	}
	rl.enabled.Store(cfg.Enabled)
	return rl
}

// IsEnabled returns whether rate limiting is enabled.
func (rl *AntiEntropyRateLimiter) IsEnabled() bool {
	return rl.enabled.Load()
}

// SetEnabled enables or disables rate limiting.
func (rl *AntiEntropyRateLimiter) SetEnabled(enabled bool) {
	wasEnabled := rl.enabled.Swap(enabled)
	if wasEnabled != enabled {
		if enabled {
			log.Info("[RATELIMIT] Anti-entropy rate limiting enabled")
		} else {
			log.Info("[RATELIMIT] Anti-entropy rate limiting disabled")
		}
	}
}

// WaitForBucket waits until a bucket sync is allowed.
func (rl *AntiEntropyRateLimiter) WaitForBucket(ctx context.Context) error {
	if !rl.enabled.Load() {
		return nil
	}
	return rl.BucketLimiter.Wait(ctx)
}

// WaitForEntries waits until the specified number of entries can be transferred.
func (rl *AntiEntropyRateLimiter) WaitForEntries(ctx context.Context, count int) error {
	if !rl.enabled.Load() {
		return nil
	}
	return rl.EntryLimiter.WaitN(ctx, count)
}

// WaitForBytes waits until the specified bytes can be transferred.
func (rl *AntiEntropyRateLimiter) WaitForBytes(ctx context.Context, bytes int64) error {
	if !rl.enabled.Load() {
		return nil
	}
	return rl.BandwidthLimiter.WaitForBytes(ctx, bytes)
}

// AcquireSync acquires a sync slot.
func (rl *AntiEntropyRateLimiter) AcquireSync(ctx context.Context) error {
	if !rl.enabled.Load() {
		return nil
	}
	return rl.SyncLimiter.Acquire(ctx)
}

// ReleaseSync releases a sync slot.
func (rl *AntiEntropyRateLimiter) ReleaseSync() {
	if !rl.enabled.Load() {
		return
	}
	rl.SyncLimiter.Release()
}

// TryAcquireSync tries to acquire a sync slot without blocking.
func (rl *AntiEntropyRateLimiter) TryAcquireSync() bool {
	if !rl.enabled.Load() {
		return true
	}
	return rl.SyncLimiter.TryAcquire()
}

// Stats returns combined statistics.
type AntiEntropyRateLimiterStats struct {
	Enabled     bool                    `json:"enabled"`
	Bucket      RateLimiterStats        `json:"bucket"`
	Entry       RateLimiterStats        `json:"entry"`
	Bandwidth   BandwidthLimiterStats   `json:"bandwidth"`
	Concurrency ConcurrencyLimiterStats `json:"concurrency"`
}

func (rl *AntiEntropyRateLimiter) Stats() AntiEntropyRateLimiterStats {
	return AntiEntropyRateLimiterStats{
		Enabled:     rl.enabled.Load(),
		Bucket:      rl.BucketLimiter.Stats(),
		Entry:       rl.EntryLimiter.Stats(),
		Bandwidth:   rl.BandwidthLimiter.Stats(),
		Concurrency: rl.SyncLimiter.Stats(),
	}
}

// UpdateConfig dynamically updates rate limit configuration.
func (rl *AntiEntropyRateLimiter) UpdateConfig(cfg AntiEntropyRateLimiterConfig) {
	rl.enabled.Store(cfg.Enabled)
	rl.BucketLimiter.SetRate(cfg.BucketsPerSecond)
	rl.BucketLimiter.SetBurst(cfg.BucketBurst)
	rl.EntryLimiter.SetRate(cfg.EntriesPerSecond)
	rl.EntryLimiter.SetBurst(cfg.EntryBurst)
	rl.BandwidthLimiter.SetRate(cfg.BytesPerSecond)
	log.Debug("[RATELIMIT] Config updated: enabled=%v, buckets=%.1f/s, entries=%.1f/s, bandwidth=%d B/s",
		cfg.Enabled, cfg.BucketsPerSecond, cfg.EntriesPerSecond, cfg.BytesPerSecond)
}
