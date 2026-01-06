# Rate Limiting

This document describes the rate limiting implementations used to control resource usage in the kvstore system.

## Overview

Rate limiting prevents system overload by controlling the rate of operations. The kvstore uses multiple rate limiting strategies, primarily for anti-entropy synchronization.

**Location:** `pkg/ratelimit/ratelimit.go`

## Token Bucket Algorithm

The primary rate limiter uses a token bucket algorithm:

```
┌─────────────────────────────────────────────────────────────────┐
│                      Token Bucket                                │
│                                                                  │
│   Tokens added at rate R per second                             │
│                    ↓                                             │
│   ┌─────────────────────────────────────────┐                   │
│   │  ████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░  │  ← Bucket         │
│   │  ↑ current tokens        burst size →  │    capacity       │
│   └─────────────────────────────────────────┘                   │
│                    ↓                                             │
│   Operations consume tokens                                      │
│                                                                  │
│   If tokens available: allow operation                          │
│   If not: wait or reject                                        │
└─────────────────────────────────────────────────────────────────┘
```

## Implementations

### RateLimiter (Operations/Second)

```go
// pkg/ratelimit/ratelimit.go:14-28
type RateLimiter struct {
    ratePerSecond float64
    burstSize     int

    tokens     float64
    lastRefill time.Time
    mu         sync.Mutex

    // Stats
    allowed atomic.Int64
    denied  atomic.Int64
    waited  atomic.Int64
}
```

### Configuration

```go
// pkg/ratelimit/ratelimit.go:30-34
type RateLimiterConfig struct {
    RatePerSecond float64 // Operations per second
    BurstSize     int     // Maximum burst capacity
}
```

### Non-Blocking Check

```go
// pkg/ratelimit/ratelimit.go:54-73
func (r *RateLimiter) Allow() bool {
    return r.AllowN(1)
}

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
```

### Blocking Wait

```go
// pkg/ratelimit/ratelimit.go:75-113
func (r *RateLimiter) Wait(ctx context.Context) error {
    return r.WaitN(ctx, 1)
}

func (r *RateLimiter) WaitN(ctx context.Context, n int) error {
    // Try non-blocking first
    if r.AllowN(n) {
        return nil
    }

    // Calculate wait time
    r.mu.Lock()
    r.refillTokens()
    needed := float64(n) - r.tokens
    waitDuration := time.Duration(needed / r.ratePerSecond * float64(time.Second))
    r.mu.Unlock()

    if waitDuration <= 0 {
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
```

### Token Refill

```go
// pkg/ratelimit/ratelimit.go:115-126
func (r *RateLimiter) refillTokens() {
    now := time.Now()
    elapsed := now.Sub(r.lastRefill).Seconds()
    r.lastRefill = now

    r.tokens += elapsed * r.ratePerSecond
    if r.tokens > float64(r.burstSize) {
        r.tokens = float64(r.burstSize)
    }
}
```

## Bandwidth Limiter

For limiting data transfer rates:

```go
// pkg/ratelimit/ratelimit.go:187-200
type BandwidthLimiter struct {
    bytesPerSecond int64
    burstBytes     int64

    tokens     int64
    lastRefill time.Time
    mu         sync.Mutex

    bytesTransferred atomic.Int64
    waitTime         atomic.Int64
}
```

### Usage

```go
// pkg/ratelimit/ratelimit.go:226-267
func (b *BandwidthLimiter) WaitForBytes(ctx context.Context, bytes int64) error {
    if b.bytesPerSecond <= 0 {
        return nil // Unlimited
    }

    for bytes > 0 {
        b.mu.Lock()
        b.refillTokens()

        // Take available bytes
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

        // Calculate wait for remaining
        waitDuration := time.Duration(float64(bytes) / float64(b.bytesPerSecond) * float64(time.Second))
        b.mu.Unlock()

        timer := time.NewTimer(waitDuration)
        select {
        case <-ctx.Done():
            timer.Stop()
            return ctx.Err()
        case <-timer.C:
        }
    }

    return nil
}
```

## Concurrency Limiter

For limiting parallel operations:

```go
// pkg/ratelimit/ratelimit.go:324-333
type ConcurrencyLimiter struct {
    maxConcurrent int
    semaphore     chan struct{}

    active   atomic.Int32
    acquired atomic.Int64
    rejected atomic.Int64
}
```

### Operations

```go
// pkg/ratelimit/ratelimit.go:348-376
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

func (c *ConcurrencyLimiter) Release() {
    c.active.Add(-1)
    <-c.semaphore
}
```

## Anti-Entropy Rate Limiter

Combines all limiters for anti-entropy operations:

```go
// pkg/ratelimit/ratelimit.go:400-410
type AntiEntropyRateLimiter struct {
    BucketLimiter    *RateLimiter        // Buckets synced/sec
    EntryLimiter     *RateLimiter        // Entries transferred/sec
    BandwidthLimiter *BandwidthLimiter   // Bytes/sec
    SyncLimiter      *ConcurrencyLimiter // Concurrent syncs

    enabled atomic.Bool
}
```

### Configuration

```go
// pkg/ratelimit/ratelimit.go:412-430
type AntiEntropyRateLimiterConfig struct {
    Enabled bool

    BucketsPerSecond float64 // Max buckets to sync per second
    BucketBurst      int

    EntriesPerSecond float64 // Max entries to transfer per second
    EntryBurst       int

    BytesPerSecond int64 // Max bytes per second
    BurstBytes     int64

    MaxConcurrentSyncs int
}

func DefaultAntiEntropyRateLimiterConfig() AntiEntropyRateLimiterConfig {
    return AntiEntropyRateLimiterConfig{
        Enabled:            true,
        BucketsPerSecond:   10,
        BucketBurst:        20,
        EntriesPerSecond:   1000,
        EntryBurst:         2000,
        BytesPerSecond:     5 * 1024 * 1024,  // 5 MB/s
        BurstBytes:         10 * 1024 * 1024, // 10 MB burst
        MaxConcurrentSyncs: 2,
    }
}
```

### Usage Methods

```go
// pkg/ratelimit/ratelimit.go:484-530
func (rl *AntiEntropyRateLimiter) WaitForBucket(ctx context.Context) error {
    if !rl.enabled.Load() {
        return nil
    }
    return rl.BucketLimiter.Wait(ctx)
}

func (rl *AntiEntropyRateLimiter) WaitForEntries(ctx context.Context, count int) error {
    if !rl.enabled.Load() {
        return nil
    }
    return rl.EntryLimiter.WaitN(ctx, count)
}

func (rl *AntiEntropyRateLimiter) WaitForBytes(ctx context.Context, bytes int64) error {
    if !rl.enabled.Load() {
        return nil
    }
    return rl.BandwidthLimiter.WaitForBytes(ctx, bytes)
}

func (rl *AntiEntropyRateLimiter) AcquireSync(ctx context.Context) error {
    if !rl.enabled.Load() {
        return nil
    }
    return rl.SyncLimiter.Acquire(ctx)
}

func (rl *AntiEntropyRateLimiter) ReleaseSync() {
    if !rl.enabled.Load() {
        return
    }
    rl.SyncLimiter.Release()
}
```

### Dynamic Updates

```go
// pkg/ratelimit/ratelimit.go:552-561
func (rl *AntiEntropyRateLimiter) UpdateConfig(cfg AntiEntropyRateLimiterConfig) {
    rl.enabled.Store(cfg.Enabled)
    rl.BucketLimiter.SetRate(cfg.BucketsPerSecond)
    rl.BucketLimiter.SetBurst(cfg.BucketBurst)
    rl.EntryLimiter.SetRate(cfg.EntriesPerSecond)
    rl.EntryLimiter.SetBurst(cfg.EntryBurst)
    rl.BandwidthLimiter.SetRate(cfg.BytesPerSecond)
}
```

## Statistics

```go
// pkg/ratelimit/ratelimit.go:151-159
type RateLimiterStats struct {
    RatePerSecond float64
    BurstSize     int
    CurrentTokens float64
    TotalAllowed  int64
    TotalDenied   int64
    TotalWaited   int64
    EffectiveRate float64
}

// pkg/ratelimit/ratelimit.go:533-549
type AntiEntropyRateLimiterStats struct {
    Enabled     bool
    Bucket      RateLimiterStats
    Entry       RateLimiterStats
    Bandwidth   BandwidthLimiterStats
    Concurrency ConcurrencyLimiterStats
}
```

## Usage Example

### Anti-Entropy Sync

```go
rl := ratelimit.NewAntiEntropyRateLimiter(ratelimit.DefaultAntiEntropyRateLimiterConfig())

func syncWithPeer(ctx context.Context, peer string, diffs []DifferenceRange) error {
    // Acquire sync slot
    if err := rl.AcquireSync(ctx); err != nil {
        return err
    }
    defer rl.ReleaseSync()

    for _, diff := range diffs {
        // Rate limit bucket processing
        if err := rl.WaitForBucket(ctx); err != nil {
            return err
        }

        entries := getEntriesInBucket(diff.BucketStart)

        // Rate limit entries
        if err := rl.WaitForEntries(ctx, len(entries)); err != nil {
            return err
        }

        // Rate limit bandwidth
        totalBytes := calculateSize(entries)
        if err := rl.WaitForBytes(ctx, totalBytes); err != nil {
            return err
        }

        // Send entries
        sendToPeer(peer, entries)
    }

    return nil
}
```

### Simple Rate Limiting

```go
limiter := ratelimit.NewRateLimiter(ratelimit.RateLimiterConfig{
    RatePerSecond: 100,
    BurstSize:     200,
})

for _, request := range requests {
    // Block until allowed
    if err := limiter.Wait(ctx); err != nil {
        return err
    }
    processRequest(request)
}
```

### Non-Blocking Check

```go
if limiter.Allow() {
    processRequest(request)
} else {
    returnRateLimitError()
}
```

## Configuration Guidelines

### Conservative (Low Impact)

```go
AntiEntropyRateLimiterConfig{
    BucketsPerSecond:   5,
    EntriesPerSecond:   500,
    BytesPerSecond:     1 * 1024 * 1024, // 1 MB/s
    MaxConcurrentSyncs: 1,
}
```

### Aggressive (Fast Sync)

```go
AntiEntropyRateLimiterConfig{
    BucketsPerSecond:   50,
    EntriesPerSecond:   5000,
    BytesPerSecond:     20 * 1024 * 1024, // 20 MB/s
    MaxConcurrentSyncs: 4,
}
```

### Disabled (Testing Only)

```go
AntiEntropyRateLimiterConfig{
    Enabled: false,
}
```

## Related Documentation

- [Merkle Trees](merkle-trees.md) - Anti-entropy uses rate limiting
- [Connection Pooling](connection-pooling.md) - Network resource management

## References

- Token Bucket Algorithm: https://en.wikipedia.org/wiki/Token_bucket
- Leaky Bucket: https://en.wikipedia.org/wiki/Leaky_bucket
- Guava RateLimiter: https://github.com/google/guava/wiki/RateLimiter
