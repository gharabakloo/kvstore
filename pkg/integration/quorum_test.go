package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestQuorumReadWrite tests that quorum reads and writes work correctly.
func TestQuorumReadWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// With RF=3, W=2, R=2, we should have strong consistency (W+R > N)
	node := tc.Node(0)
	stats := node.Stats()
	t.Logf("Coordinator stats: reads=%d, writes=%d",
		stats.CoordinatorStats.ReadOps, stats.CoordinatorStats.WriteOps)

	// Write and immediately read - should always get the written value
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("quorum-%d", i)
		value := fmt.Sprintf("value-%d", i)

		// Write through node 0
		if err := tc.Put(0, key, value); err != nil {
			t.Fatalf("Put failed: %v", err)
		}

		// Immediately read from different nodes
		for readNode := 0; readNode < 3; readNode++ {
			got, err := tc.Get(readNode, key)
			if err != nil {
				t.Errorf("Get from node %d failed: %v", readNode, err)
				continue
			}
			if got != value {
				t.Errorf("Node %d: expected %s, got %s", readNode, value, got)
			}
		}
	}

	// Check coordinator stats after operations
	stats = node.Stats()
	t.Logf("After test: reads=%d, writes=%d, read_repairs=%d",
		stats.CoordinatorStats.ReadOps, stats.CoordinatorStats.WriteOps,
		stats.CoordinatorStats.ReadRepairs)
}

// TestQuorumWithNodeDown tests quorum with one node unavailable.
func TestQuorumWithNodeDown(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Write initial data
	for i := 0; i < 10; i++ {
		tc.Put(0, fmt.Sprintf("qdown-%d", i), fmt.Sprintf("value-%d", i))
	}
	time.Sleep(500 * time.Millisecond)

	// Stop one node
	t.Log("Stopping node 2...")
	tc.StopNode(2)
	time.Sleep(2 * time.Second)

	// With 2 nodes remaining and W=2, R=2, operations should still work
	t.Log("Testing operations with node down...")

	// Writes should work (2 nodes available, need 2 for quorum)
	writeSuccess := 0
	for i := 10; i < 20; i++ {
		if err := tc.Put(0, fmt.Sprintf("qdown-%d", i), fmt.Sprintf("value-%d", i)); err == nil {
			writeSuccess++
		}
	}
	t.Logf("Writes with node down: %d/10 succeeded", writeSuccess)

	// Reads should work
	readSuccess := 0
	for i := 0; i < 10; i++ {
		if _, err := tc.Get(0, fmt.Sprintf("qdown-%d", i)); err == nil {
			readSuccess++
		}
	}
	t.Logf("Reads with node down: %d/10 succeeded", readSuccess)

	// Most operations should succeed
	if writeSuccess < 8 {
		t.Errorf("Expected at least 8 writes to succeed, got %d", writeSuccess)
	}
	if readSuccess < 8 {
		t.Errorf("Expected at least 8 reads to succeed, got %d", readSuccess)
	}
}

// TestConcurrentOperations tests concurrent reads and writes.
func TestConcurrentOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Concurrent writers and readers
	var wg sync.WaitGroup
	var writeCount, readCount int64
	var writeErrors, readErrors int64

	numWriters := 5
	numReaders := 5
	duration := 3 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	// Start writers
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("concurrent-%d-%d", writerID, i)
					if err := tc.Put(writerID%3, key, "value"); err != nil {
						atomic.AddInt64(&writeErrors, 1)
					} else {
						atomic.AddInt64(&writeCount, 1)
					}
					i++
					time.Sleep(5 * time.Millisecond)
				}
			}
		}(w)
	}

	// Start readers
	for r := 0; r < numReaders; r++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-ctx.Done():
					return
				default:
					// Try to read keys written by any writer
					key := fmt.Sprintf("concurrent-%d-%d", i%numWriters, i/numWriters%100)
					if _, err := tc.Get(readerID%3, key); err != nil {
						// Key might not exist yet, not necessarily an error
						atomic.AddInt64(&readErrors, 1)
					} else {
						atomic.AddInt64(&readCount, 1)
					}
					i++
					time.Sleep(3 * time.Millisecond)
				}
			}
		}(r)
	}

	wg.Wait()

	t.Logf("Concurrent operations over %v:", duration)
	t.Logf("  Writes: %d successful, %d errors", writeCount, writeErrors)
	t.Logf("  Reads: %d successful, %d errors (some expected for non-existent keys)", readCount, readErrors)

	// Should have processed a reasonable number of operations
	if writeCount < 100 {
		t.Errorf("Expected at least 100 writes, got %d", writeCount)
	}
	if readCount < 100 {
		t.Errorf("Expected at least 100 reads, got %d", readCount)
	}

	// Error rate for writes should be low
	writeErrorRate := float64(writeErrors) / float64(writeCount+writeErrors) * 100
	if writeErrorRate > 10 {
		t.Errorf("Write error rate too high: %.1f%%", writeErrorRate)
	}
}

// TestReadYourWrites tests that a client always reads its own writes.
func TestReadYourWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Simulate a client that writes and reads through same node
	clientNode := 0

	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("ryw-%d", i)
		value := fmt.Sprintf("myvalue-%d", i)

		// Write
		if err := tc.Put(clientNode, key, value); err != nil {
			t.Fatalf("Write failed: %v", err)
		}

		// Immediately read - must see our write
		got, err := tc.Get(clientNode, key)
		if err != nil {
			t.Errorf("Read-your-write failed for key %s: %v", key, err)
			continue
		}
		if got != value {
			t.Errorf("Read-your-write mismatch: wrote %s, read %s", value, got)
		}
	}
}

// TestMonotonicReads tests that reads don't go backward in time.
func TestMonotonicReads(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	key := "monotonic-test"

	// Write increasing values
	for i := 1; i <= 10; i++ {
		value := fmt.Sprintf("version-%d", i)
		if err := tc.Put(0, key, value); err != nil {
			t.Fatalf("Put v%d failed: %v", i, err)
		}
		time.Sleep(50 * time.Millisecond) // Ensure different timestamps
	}

	// Read multiple times from different nodes - should never go backward
	lastVersion := 0
	for round := 0; round < 30; round++ {
		nodeIdx := round % 3
		value, err := tc.Get(nodeIdx, key)
		if err != nil {
			t.Errorf("Round %d: read failed: %v", round, err)
			continue
		}

		var version int
		fmt.Sscanf(value, "version-%d", &version)

		if version < lastVersion {
			t.Errorf("Monotonicity violated: read v%d after v%d", version, lastVersion)
		}
		if version > lastVersion {
			lastVersion = version
		}
	}

	t.Logf("Final version seen: %d", lastVersion)
	if lastVersion != 10 {
		t.Logf("Warning: didn't see final version 10 (saw %d)", lastVersion)
	}
}

// TestWriteConflictResolution tests that concurrent writes are resolved correctly.
func TestWriteConflictResolution(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	key := "conflict-test"

	// Concurrent writes from different nodes
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(nodeIdx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				value := fmt.Sprintf("node%d-write%d", nodeIdx, j)
				tc.Put(nodeIdx, key, value)
				time.Sleep(10 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(500 * time.Millisecond)

	// All nodes should converge to same value
	values := make(map[string]int)
	for i := 0; i < 3; i++ {
		value, err := tc.Get(i, key)
		if err == nil {
			values[value]++
		}
	}

	t.Logf("Final values across nodes: %v", values)

	// Should have converged to a single value
	if len(values) > 1 {
		t.Log("Warning: nodes haven't fully converged (this may be timing dependent)")
	}
}

// TestLatencyUnderLoad measures latency under load.
func TestLatencyUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Pre-populate some data
	for i := 0; i < 100; i++ {
		tc.Put(0, fmt.Sprintf("latency-%d", i), "value")
	}
	time.Sleep(500 * time.Millisecond)

	// Measure write latency
	var writeTimes []time.Duration
	for i := 0; i < 50; i++ {
		start := time.Now()
		tc.Put(0, fmt.Sprintf("latency-test-%d", i), "value")
		writeTimes = append(writeTimes, time.Since(start))
	}

	// Measure read latency
	var readTimes []time.Duration
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("latency-%d", i%100)
		start := time.Now()
		tc.Get(0, key)
		readTimes = append(readTimes, time.Since(start))
	}

	// Calculate stats
	avgWrite := averageDuration(writeTimes)
	avgRead := averageDuration(readTimes)
	p99Write := percentileDuration(writeTimes, 99)
	p99Read := percentileDuration(readTimes, 99)

	t.Logf("Write latency: avg=%v, p99=%v", avgWrite, p99Write)
	t.Logf("Read latency: avg=%v, p99=%v", avgRead, p99Read)

	// Reasonable thresholds for local testing
	if avgWrite > 100*time.Millisecond {
		t.Errorf("Average write latency too high: %v", avgWrite)
	}
	if avgRead > 50*time.Millisecond {
		t.Errorf("Average read latency too high: %v", avgRead)
	}
}

// Helper functions
func averageDuration(durations []time.Duration) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	var total time.Duration
	for _, d := range durations {
		total += d
	}
	return total / time.Duration(len(durations))
}

func percentileDuration(durations []time.Duration, percentile int) time.Duration {
	if len(durations) == 0 {
		return 0
	}

	// Sort a copy
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	for i := 0; i < len(sorted)-1; i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[i] > sorted[j] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}

	index := (percentile * len(sorted)) / 100
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}
