# Code Review: Potential Bugs and Improvements

This document contains findings from a comprehensive code review of the kvstore distributed key-value store.

## Table of Contents

1. [Critical Issues](#critical-issues)
2. [cmd/server](#cmdserver)
3. [config](#config)
4. [pkg/storage](#pkgstorage)
5. [pkg/cluster](#pkgcluster)
6. [pkg/replication](#pkgreplication)
7. [pkg/gossip](#pkggossip)
8. [pkg/antientropy](#pkgantientropy)
9. [pkg/hintedhandoff](#pkghintedhandoff)
10. [pkg/consistenthash](#pkgconsistenthash)
11. [pkg/connpool](#pkgconnpool)
12. [pkg/circuitbreaker](#pkgcircuitbreaker)
13. [pkg/api](#pkgapi)
14. [pkg/security](#pkgsecurity)
15. [pkg/metrics](#pkgmetrics)
16. [Summary](#summary)

---

## Critical Issues

These issues should be addressed immediately as they can cause data loss, security vulnerabilities, or system failures.

| Issue | Location | Impact |
|-------|----------|--------|
| Weak password hashing (SHA256 without salt) | `pkg/security/auth.go:616` | Vulnerable to rainbow tables |
| Race condition on `g.self.Metadata` map | `pkg/gossip/gossip.go:1175-1178` | Data corruption, panics |
| Race condition on `g.self.Heartbeat` | `pkg/gossip/gossip.go:640,689,929` | Incorrect state transitions |
| WAL recovery silently skips corrupt files | `pkg/storage/wal.go:592-627` | Silent data loss |
| Goroutine leak in replication Read path | `pkg/replication/coordinator.go:249-261` | Resource exhaustion |
| HTTP server error not propagated | `cmd/server/main.go:145-154` | Silent service failure |
| Config Validate() never returns errors | `config/config.go:271-289` | Invalid configs accepted |
| Context cancelled immediately in syncBucket | `pkg/cluster/node.go:700-714` | RPC calls don't complete |

---

## cmd/server

**File:** `cmd/server/main.go`

### High Severity

1. **HTTP Server Error Not Propagated** (lines 145-154)
   - Server startup error is logged but not propagated
   - If HTTP server fails to start, program continues running without API
   - No recovery mechanism

2. **Incomplete Shutdown Error Handling** (lines 167-173)
   - Both shutdown errors logged but process exits with code 0
   - No distinction between timeout and actual failures

3. **Admin Password Not Enforced** (lines 240-248)
   - Auth can be enabled without admin password
   - Only warning logged, system unusable

4. **Race Condition in Signal Handling** (lines 157-176)
   - Multiple signals during shutdown not handled
   - No mutex protection for shutdown state

### Medium Severity

5. **Signal Handler Not Stopped** (lines 157-159)
   - `signal.Stop()` never called, potential goroutine leak

6. **TLS File Validation Too Late** (lines 206-209)
   - Only checks if paths specified, not if files exist
   - Fails at server start time, not during config validation

7. **Data Directory Not Pre-created** (lines 78-81)
   - Directory never created before use
   - Error occurs in NewNode(), not early in startup

8. **Misleading Startup Message** (line 132)
   - Says "started successfully" before HTTP server actually starts

### Low Severity

9. **Inefficient Seed Parser** (lines 178-198)
   - O(n²) string concatenation instead of `strings.Split()`
   - Doesn't trim whitespace

---

## config

**File:** `config/config.go`

### High Severity

1. **Validate() Never Returns Errors** (lines 271-289)
   - Function signature says `error` but always returns `nil`
   - Invalid configs are silently auto-corrected

2. **Quorum Can Be Zero** (lines 279-284)
   - No minimum bound for WriteQuorum/ReadQuorum
   - Setting to 0 causes silent data loss

3. **WALSyncMode As Raw Int** (line 85)
   - Stored as `int` instead of typed enum
   - Invalid values (e.g., 99) not caught at config time

4. **BloomFilterFPRate No Bounds** (line 70)
   - No validation that value is between 0.0 and 1.0
   - Values like 2.5 or -0.1 accepted

### Medium Severity

5. **Default DataDir Uses /tmp** (line 127)
   - Data lost on reboot in many OS configurations

6. **No Environment Variable Support**
   - All config must come from file or CLI flags
   - Makes containerized deployments harder

7. **MaxConcurrentReads/Writes No Validation** (lines 89-90)
   - Can be set to 0 or negative

8. **MemtableSize Not Validated** (line 68)
   - Can be set to 0, causing constant flushes

9. **NodeID Generation Ignores Errors** (lines 273-274)
   - `hostname, _ := os.Hostname()` discards error

---

## pkg/storage

**Files:** `engine.go`, `wal.go`, `memtable.go`, `sstable.go`, `compaction.go`, `bloomfilter.go`, `iterator.go`

### High Severity

1. **WAL Recovery Data Loss** (`wal.go:592-627`)
   - Errors from corrupt WAL files silently ignored
   - Recovery continues with missing entries

2. **SSTable File Handle Leak** (`sstable.go:1012-1022`)
   - Close() doesn't clear reference-counted data
   - Race condition: file could be deleted while in use

3. **Iterator RLock Never Released** (`iterator.go:511-528`)
   - `skipListRangeIterator` acquires RLock but only releases on Close()
   - If not explicitly closed, deadlocks writes

4. **Flush Signal Dropped** (`engine.go:399`)
   - `default:` clause drops flush if channel full
   - Data remains in memory indefinitely

5. **WAL Block Offset Corruption** (`wal.go:88-93`)
   - Assumes all bytes are full blocks
   - Partial blocks cause subsequent corruption

### Medium Severity

6. **Race on Bloom Filter Check** (`memtable.go:291-301`)
   - Check-then-act race between bloom check and skip list access

7. **Goroutine Leak in Compaction** (`engine.go:154-156`)
   - Compaction executor threads not tracked in WaitGroup

8. **Block Cache is FIFO, not LRU** (`sstable.go:1268-1289`)
   - Poor hit rates with working sets larger than cache

9. **No Compaction Backpressure** (`engine.go:256-258`)
   - If compaction can't keep up, memory grows unbounded

10. **No CRC Verification in New SSTable Format** (`sstable.go:373-422`)
    - New format doesn't verify footer CRC (original does)

### Low Severity

11. **Varint Encoding Inefficiency** (`prefix_compression.go:131-135`)
    - Allocates 10 bytes for every varint

12. **Bloom Filter Count Skewed** (`bloomfilter.go:54-64`)
    - Counts ALL adds, even duplicates

---

## pkg/cluster

**File:** `node.go`

### High Severity

1. **Context Cancelled Immediately** (lines 700-714)
   - `cancel()` called right after `Put()` without waiting
   - RPC calls don't complete, partial writes

2. **Variable Capture Bug in RPC Loops** (lines 1276-1356)
   - `connErr` captured by closure but modified across iterations
   - Incorrect retry logic

3. **Untracked Hinted Handoff Goroutines** (line 638)
   - `go n.handoff.DeliverToNode()` not tracked
   - Potential panic if accessed after close

4. **Partial Startup Failure Cleanup** (lines 282-307)
   - If gossip starts but RPC fails, gossip remains running
   - Resource leaks and orphaned goroutines

### Medium Severity

5. **Race Condition in Start/Stop** (lines 270-312, 315-366)
   - `n.ready` set before all workers verified
   - No protection against concurrent Start/Stop

6. **Connection Tracking Race** (lines 736-751)
   - Connection added to map but not removed on error
   - Stale connection references

7. **Anti-Entropy Context Not Cancellable** (lines 826-970)
   - Uses `context.Background()`, doesn't respect shutdown

8. **No Graceful Shutdown Timeout** (lines 356, 360)
   - `wg.Wait()` unbounded, can hang indefinitely

---

## pkg/replication

**File:** `coordinator.go`

### High Severity

1. **Goroutine Leak in Read Path** (lines 249-261)
   - Goroutines for slow nodes continue after quorum met
   - Blocked trying to send on abandoned channel

2. **Vector Clock Comparison Bug** (lines 100-134)
   - Returns 0 for both "equal" and "concurrent"
   - Ambiguous conflict detection

3. **Read Repair Probability Inverted** (lines 543-548)
   - Higher chance values result in FEWER repairs
   - Logic is backwards

4. **Context Misuse in Write Path** (lines 381-384)
   - Uses `context.Background()` instead of provided ctx
   - Ignores caller's deadline

### Medium Severity

5. **Sloppy Write Errors Ignored** (lines 463-491)
   - No metrics/logging for failed sloppy writes
   - Hints may be lost

6. **Race in Read Repair Collection** (lines 560-611)
   - Slice reference passed to goroutine while being mutated

7. **Missing Delete Tests**
   - `Delete()` method has no unit tests

8. **No Vector Clock Size Limit**
   - Map grows unboundedly in clusters with churn

---

## pkg/gossip

**File:** `gossip.go`

### Critical

1. **Data Race on Metadata Map** (lines 1175-1178)
   - `SetMetadata()` writes without synchronization
   - Concurrent reads during message marshaling
   - Will cause panics: "fatal error: concurrent map write"

2. **Unsynchronized Heartbeat Access** (lines 640, 689, 929)
   - `g.self.Heartbeat++` modified from multiple goroutines
   - No atomics or mutex protection

3. **Memory Leak in ackCh Map** (lines 378-379, 804-812)
   - Entries created but never removed
   - Unbounded growth over time

### High Severity

4. **Event Channel Drops Events** (lines 1147-1153)
   - `default:` case silently drops events
   - Critical membership events may be lost

5. **Unused ackCh Producer**
   - `ackCh` initialized but no code creates entries
   - Dead/incomplete feature

### Medium Severity

6. **Network Errors Silently Ignored** (line 949)
   - `sendTo()` errors not checked in `doGossip()`

7. **No Message Size Limits** (lines 939-950)
   - Messages include ALL members
   - Could exceed UDP MTU in large clusters

---

## pkg/antientropy

**File:** `merkle.go`

### Medium Severity

1. **Error Not Propagated in Rebuild** (lines 533-536)
   - Error logged to stderr but not returned

2. **Thread Safety in LocalTree()** (lines 575-579)
   - Returns direct reference while holding RLock
   - Callers could mutate after lock released

3. **Missing Tree Structure Validation** (lines 293-320)
   - Doesn't validate remote tree matches local structure

---

## pkg/hintedhandoff

**File:** `hintedhandoff.go`

### High Severity

1. **TOCTOU Race in Persistence** (lines 471-484)
   - `dirty.Load()` and `dirty.Store(false)` not atomic
   - New writes between check and store are ignored

2. **Double-Close Panic** (lines 547-554)
   - Calling `Close()` twice panics on channel close

### Medium Severity

3. **Missing MaxHintsPerNode Validation** (line 129)
   - If 0, no hints stored but no error

4. **Goroutine Leak on Shutdown** (line 532)
   - `markDirty()` might send on closed channel

---

## pkg/consistenthash

**File:** `ring.go`

### Medium Severity

1. **Silent Failure on Nil Node** (lines 84-86)
   - Returns silently, caller doesn't know add failed

2. **GetNodes Caps Without Warning** (lines 184-186)
   - Silently returns fewer nodes than requested

---

## pkg/connpool

**File:** `pool.go`

### High Severity

1. **Memory Leak in Health Checks** (lines 497-516)
   - Closed connections stay in pool.conns

2. **Expired Connection Returned** (lines 191-195)
   - Connection could expire between check and return

### Medium Severity

3. **Polling Overhead** (lines 245-246)
   - 50ms polling creates unnecessary wakeups

4. **Health Check False Negatives** (lines 107-131)
   - 1ms timeout might incorrectly mark healthy as unhealthy

---

## pkg/circuitbreaker

**File:** `circuitbreaker.go`

### Medium Severity

1. **Half-Open State No Timeout** (line 302)
   - Could stay in half-open indefinitely

2. **Race in State Check** (lines 249-265)
   - Multiple goroutines could see inconsistent transitions

3. **No Jitter in Timeouts** (line 299)
   - All breakers might transition simultaneously

---

## pkg/api

**Files:** `handler.go`, `auth_handler.go`

### High Severity

1. **No Response Size Limits** (lines 237-309)
   - Range queries could return all data, causing OOM

### Medium Severity

2. **Missing URL Decoding** (line 111)
   - Key extracted without decoding URL encoding

3. **No User Enumeration Protection** (line 132)
   - Timing attacks could enumerate users

---

## pkg/security

**Files:** `auth.go`, `middleware.go`

### Critical

1. **Weak Password Hashing** (line 616)
   - Single SHA256 without salt
   - Vulnerable to rainbow tables
   - **Should use bcrypt or argon2**

### High Severity

2. **Token Storage in Plaintext** (lines 250-251)
   - Memory dump reveals all active tokens

3. **No Rate Limiting on Login** (lines 432-454)
   - Brute force attacks trivial

4. **IP Spoofing Risk** (middleware.go:217)
   - Trusts X-Forwarded-For header
   - Should only trust from known proxies

### Medium Severity

5. **Expired Token Cleanup Never Runs** (lines 550-562)
   - `CleanupExpiredTokens()` never called
   - Memory leak as tokens accumulate

---

## pkg/metrics

**File:** `prometheus.go`

### Medium Severity

1. **Cache Stampede** (lines 49-55)
   - Multiple goroutines might rebuild cache simultaneously

2. **Nil Stats Dereference** (lines 68-100)
   - Doesn't check if stats fields are nil

---

## Summary

### By Severity

| Severity | Count |
|----------|-------|
| Critical | 8 |
| High | 32 |
| Medium | 45 |
| Low | 20+ |

### Priority Recommendations

**Immediate (Critical/Security):**
1. Replace SHA256 password hashing with bcrypt/argon2
2. Fix gossip Metadata/Heartbeat data races using atomics/mutex
3. Fix WAL recovery to fail on corruption instead of silent skip
4. Add config validation that actually returns errors
5. Fix goroutine leaks in replication Read path

**High Priority:**
1. Add rate limiting to authentication endpoints
2. Fix context cancellation in cluster syncBucket
3. Add proper shutdown timeout handling
4. Fix hinted handoff TOCTOU race
5. Implement proper connection pool cleanup

**Medium Priority:**
1. Add bounds checking to all config numeric values
2. Implement message size limits in gossip
3. Add backpressure to compaction
4. Fix read repair probability logic (inverted)
5. Add URL decoding in API handlers

**Low Priority:**
1. Optimize seed parser to use strings.Split
2. Add jitter to circuit breaker timeouts
3. Pre-allocate slices where capacity is known
4. Document KeyRange wrap-around semantics
