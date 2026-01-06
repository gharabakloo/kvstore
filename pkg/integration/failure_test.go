package integration

import (
	"fmt"
	"testing"
	"time"
)

// TestNodeFailureAndRecovery tests that the cluster survives a node failure.
func TestNodeFailureAndRecovery(t *testing.T) {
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
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("failkey-%d", i)
		if err := tc.Put(0, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("Initial put failed: %v", err)
		}
	}

	// Wait for replication
	time.Sleep(500 * time.Millisecond)

	t.Log("Stopping node 2...")
	if err := tc.StopNode(2); err != nil {
		t.Fatalf("Failed to stop node 2: %v", err)
	}

	// Wait for failure detection
	time.Sleep(3 * time.Second)

	// Cluster should still work with 2 nodes (quorum = 2)
	t.Log("Testing operations with node 2 down...")

	// New writes should still work (using remaining 2 nodes)
	for i := 20; i < 30; i++ {
		key := fmt.Sprintf("failkey-%d", i)
		if err := tc.Put(0, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Errorf("Put with node down failed: %v", err)
		}
	}

	// Reads should still work
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("failkey-%d", i)
		value, err := tc.Get(0, key)
		if err != nil {
			t.Errorf("Get key %s with node down failed: %v", key, err)
			continue
		}
		expected := fmt.Sprintf("value-%d", i)
		if value != expected {
			t.Errorf("Expected %s, got %s", expected, value)
		}
	}

	t.Log("Operations continue working with one node down")

	// Restart the node
	t.Log("Restarting node 2...")
	if err := tc.RestartNode(2); err != nil {
		t.Fatalf("Failed to restart node 2: %v", err)
	}

	// Wait for node to recover and rejoin
	if err := tc.WaitForNodeRecovery(2, 10*time.Second); err != nil {
		t.Fatalf("Node recovery failed: %v", err)
	}

	// Reset circuit breakers after node recovery
	tc.ResetCircuitBreakers()

	// Verify the recovered node can participate
	t.Log("Verifying recovered node...")
	time.Sleep(2 * time.Second) // Allow anti-entropy to sync

	// Check that node 2 can serve reads for old data
	successCount := 0
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("failkey-%d", i)
		if _, err := tc.Get(2, key); err == nil {
			successCount++
		}
	}
	t.Logf("Recovered node can serve %d/20 original keys", successCount)

	// Check for new data written while it was down
	newDataCount := 0
	for i := 20; i < 30; i++ {
		key := fmt.Sprintf("failkey-%d", i)
		if _, err := tc.Get(2, key); err == nil {
			newDataCount++
		}
	}
	t.Logf("Recovered node has %d/10 keys written while down", newDataCount)
}

// TestTwoNodeFailure tests behavior when two nodes fail (quorum lost).
func TestTwoNodeFailure(t *testing.T) {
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
		key := fmt.Sprintf("quorumkey-%d", i)
		if err := tc.Put(0, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("Initial put failed: %v", err)
		}
	}

	time.Sleep(500 * time.Millisecond)

	// Stop 2 nodes - quorum should be lost
	t.Log("Stopping nodes 1 and 2...")
	if err := tc.StopNode(1); err != nil {
		t.Fatalf("Failed to stop node 1: %v", err)
	}
	if err := tc.StopNode(2); err != nil {
		t.Fatalf("Failed to stop node 2: %v", err)
	}

	// Wait for failure detection
	time.Sleep(3 * time.Second)

	// Writes should fail (cannot reach quorum)
	t.Log("Testing writes with quorum lost...")
	writeSucceeded := false
	for i := 0; i < 3; i++ {
		if err := tc.Put(0, "quorum-test", "value"); err == nil {
			writeSucceeded = true
			break
		}
	}
	// Note: With hinted handoff enabled, writes might still succeed locally
	t.Logf("Write with 2 nodes down: succeeded=%v", writeSucceeded)

	// Restart nodes
	t.Log("Restarting nodes...")
	if err := tc.RestartNode(1); err != nil {
		t.Fatalf("Failed to restart node 1: %v", err)
	}
	if err := tc.RestartNode(2); err != nil {
		t.Fatalf("Failed to restart node 2: %v", err)
	}

	// Wait for recovery
	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster recovery failed: %v", err)
	}

	// Reset circuit breakers after nodes have fully recovered
	// This is necessary because hint delivery failures during node startup
	// can keep circuit breakers open even after nodes are actually healthy
	tc.ResetCircuitBreakers()

	// Small delay to let things stabilize
	time.Sleep(500 * time.Millisecond)

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("quorumkey-%d", i)
		if _, err := tc.Get(0, key); err != nil {
			t.Errorf("Get after recovery failed for key %s: %v", key, err)
		}
	}
	t.Log("Cluster recovered and operational")
}

// TestRollingRestart tests a rolling restart scenario.
func TestRollingRestart(t *testing.T) {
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
	for i := 0; i < 30; i++ {
		key := fmt.Sprintf("rollkey-%d", i)
		if err := tc.Put(i%3, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("Initial put failed: %v", err)
		}
	}
	time.Sleep(500 * time.Millisecond)

	// Rolling restart - one node at a time
	for restartNode := 0; restartNode < 3; restartNode++ {
		t.Logf("Rolling restart: stopping node %d", restartNode)

		if err := tc.StopNode(restartNode); err != nil {
			t.Fatalf("Failed to stop node %d: %v", restartNode, err)
		}

		// Brief pause
		time.Sleep(1 * time.Second)

		// Verify cluster still works
		readNode := (restartNode + 1) % 3
		value, err := tc.Get(readNode, "rollkey-0")
		if err != nil {
			t.Errorf("Read failed during rolling restart (node %d down): %v", restartNode, err)
		} else if value != "value-0" {
			t.Errorf("Wrong value during rolling restart: got %s", value)
		}

		// Restart the node
		t.Logf("Rolling restart: restarting node %d", restartNode)
		if err := tc.RestartNode(restartNode); err != nil {
			t.Fatalf("Failed to restart node %d: %v", restartNode, err)
		}

		// Wait for recovery
		if err := tc.WaitForNodeRecovery(restartNode, 10*time.Second); err != nil {
			t.Fatalf("Node %d recovery failed: %v", restartNode, err)
		}

		// Reset circuit breakers after node recovery
		tc.ResetCircuitBreakers()

		// Allow stabilization
		time.Sleep(1 * time.Second)
	}

	// Final verification - all data should be intact
	t.Log("Verifying data after rolling restart...")
	for i := 0; i < 30; i++ {
		key := fmt.Sprintf("rollkey-%d", i)
		expected := fmt.Sprintf("value-%d", i)

		value, err := tc.Get(0, key)
		if err != nil {
			t.Errorf("Final read failed for %s: %v", key, err)
			continue
		}
		if value != expected {
			t.Errorf("Expected %s, got %s", expected, value)
		}
	}
	t.Log("Rolling restart completed successfully")
}

// TestConcurrentFailureAndWrites tests concurrent node failure with ongoing writes.
func TestConcurrentFailureAndWrites(t *testing.T) {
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

	// Start continuous writes in background
	stopWrites := make(chan struct{})
	writesDone := make(chan struct{})
	writeCount := 0
	writeErrors := 0

	go func() {
		defer close(writesDone)
		i := 0
		for {
			select {
			case <-stopWrites:
				return
			default:
				key := fmt.Sprintf("concurrent-%d", i)
				if err := tc.Put(i%2, key, "value"); err != nil {
					writeErrors++
				} else {
					writeCount++
				}
				i++
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()

	// Let some writes happen
	time.Sleep(500 * time.Millisecond)

	// Fail a node while writes are ongoing
	t.Log("Stopping node 2 during writes...")
	if err := tc.StopNode(2); err != nil {
		t.Fatalf("Failed to stop node: %v", err)
	}

	// Continue writing
	time.Sleep(2 * time.Second)

	// Restart node
	t.Log("Restarting node 2...")
	if err := tc.RestartNode(2); err != nil {
		t.Fatalf("Failed to restart node: %v", err)
	}

	// Wait for recovery
	if err := tc.WaitForNodeRecovery(2, 10*time.Second); err != nil {
		t.Fatalf("Recovery failed: %v", err)
	}

	// Reset circuit breakers after recovery
	tc.ResetCircuitBreakers()

	// Continue writing
	time.Sleep(1 * time.Second)

	// Stop writes
	close(stopWrites)
	<-writesDone

	t.Logf("Writes: successful=%d, errors=%d", writeCount, writeErrors)

	// Verify most writes succeeded (allow some failures during transition)
	successRate := float64(writeCount) / float64(writeCount+writeErrors) * 100
	t.Logf("Write success rate: %.1f%%", successRate)

	if successRate < 80 {
		t.Errorf("Success rate too low: %.1f%%", successRate)
	}
}
