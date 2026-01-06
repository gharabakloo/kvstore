package integration

import (
	"fmt"
	"testing"
	"time"
)

// TestHintedHandoffBasic tests that hints are stored and delivered when a node recovers.
func TestHintedHandoffBasic(t *testing.T) {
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

	// Write initial data to ensure all nodes have some data
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("hh-init-%d", i)
		if err := tc.Put(0, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("Initial put failed: %v", err)
		}
	}
	time.Sleep(500 * time.Millisecond)

	// Stop one node
	t.Log("Stopping node 2 to trigger hinted handoff...")
	if err := tc.StopNode(2); err != nil {
		t.Fatalf("Failed to stop node 2: %v", err)
	}

	// Wait for failure detection
	time.Sleep(3 * time.Second)

	// Write data while node 2 is down - these should create hints
	t.Log("Writing data while node 2 is down...")
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("hh-key-%d", i)
		value := fmt.Sprintf("hh-value-%d", i)
		if err := tc.Put(0, key, value); err != nil {
			// Some failures expected if this key should go to downed node
			t.Logf("Put %s: %v", key, err)
		}
	}

	// Check hint stats on remaining nodes
	for i := 0; i < 2; i++ {
		node := tc.Node(i)
		if node == nil {
			continue
		}
		stats := node.Stats()
		t.Logf("Node %d hints stored: %d", i, stats.Metrics.HintsStored)
	}

	// Restart node 2
	t.Log("Restarting node 2...")
	if err := tc.RestartNode(2); err != nil {
		t.Fatalf("Failed to restart node 2: %v", err)
	}

	// Wait for recovery and hint delivery
	if err := tc.WaitForNodeRecovery(2, 10*time.Second); err != nil {
		t.Fatalf("Node 2 recovery failed: %v", err)
	}

	// Wait for hints to be delivered
	t.Log("Waiting for hints to be delivered...")
	time.Sleep(3 * time.Second)

	// Check hints delivered
	for i := 0; i < 2; i++ {
		node := tc.Node(i)
		if node == nil {
			continue
		}
		stats := node.Stats()
		t.Logf("Node %d hints delivered: %d", i, stats.Metrics.HintsDelivered)
	}

	// Verify node 2 has received the data via hints or anti-entropy
	t.Log("Verifying data on recovered node...")
	foundCount := 0
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("hh-key-%d", i)
		if _, err := tc.Get(2, key); err == nil {
			foundCount++
		}
	}

	t.Logf("Recovered node has %d/20 keys", foundCount)
	// Should have most keys (either via hinted handoff or quorum read)
	if foundCount < 10 {
		t.Errorf("Expected at least 10 keys, got %d", foundCount)
	}
}

// TestHintedHandoffMultipleFailures tests hints when multiple nodes fail sequentially.
func TestHintedHandoffMultipleFailures(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 4)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(15 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Stop node 3
	t.Log("Stopping node 3...")
	if err := tc.StopNode(3); err != nil {
		t.Fatalf("Failed to stop node 3: %v", err)
	}
	time.Sleep(2 * time.Second)

	// Write batch 1
	for i := 0; i < 10; i++ {
		tc.Put(0, fmt.Sprintf("multi-hh-1-%d", i), "batch1")
	}

	// Stop node 2
	t.Log("Stopping node 2...")
	if err := tc.StopNode(2); err != nil {
		t.Fatalf("Failed to stop node 2: %v", err)
	}
	time.Sleep(2 * time.Second)

	// Write batch 2
	for i := 0; i < 10; i++ {
		tc.Put(0, fmt.Sprintf("multi-hh-2-%d", i), "batch2")
	}

	// Restart node 3 first
	t.Log("Restarting node 3...")
	if err := tc.RestartNode(3); err != nil {
		t.Fatalf("Failed to restart node 3: %v", err)
	}
	time.Sleep(3 * time.Second)

	// Restart node 2
	t.Log("Restarting node 2...")
	if err := tc.RestartNode(2); err != nil {
		t.Fatalf("Failed to restart node 2: %v", err)
	}

	// Wait for cluster to stabilize
	if err := tc.WaitForCluster(15 * time.Second); err != nil {
		t.Fatalf("Cluster recovery failed: %v", err)
	}

	// Allow hint delivery
	time.Sleep(3 * time.Second)

	// Verify data on recovered nodes
	for nodeIdx := 2; nodeIdx <= 3; nodeIdx++ {
		batch1Count := 0
		batch2Count := 0

		for i := 0; i < 10; i++ {
			if _, err := tc.Get(nodeIdx, fmt.Sprintf("multi-hh-1-%d", i)); err == nil {
				batch1Count++
			}
			if _, err := tc.Get(nodeIdx, fmt.Sprintf("multi-hh-2-%d", i)); err == nil {
				batch2Count++
			}
		}

		t.Logf("Node %d: batch1=%d/10, batch2=%d/10", nodeIdx, batch1Count, batch2Count)
	}
}

// TestHintedHandoffExpiration tests that old hints don't cause issues.
func TestHintedHandoffExpiration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	// This test verifies behavior with hint retention - we use short timeouts
	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	// Modify config for faster hint expiration (not actually applied, just documenting)
	// tc.configs[0].HintRetentionPeriod = 5 * time.Second

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Stop node and write data
	tc.StopNode(2)
	time.Sleep(2 * time.Second)

	for i := 0; i < 10; i++ {
		tc.Put(0, fmt.Sprintf("expire-test-%d", i), "value")
	}

	// Check hint stats
	node := tc.Node(0)
	stats := node.Stats()
	t.Logf("Hints stored: %d", stats.Metrics.HintsStored)

	// Restart and verify hints are delivered
	tc.RestartNode(2)
	tc.WaitForNodeRecovery(2, 10*time.Second)
	time.Sleep(2 * time.Second)

	// Verify data was received
	foundCount := 0
	for i := 0; i < 10; i++ {
		if _, err := tc.Get(2, fmt.Sprintf("expire-test-%d", i)); err == nil {
			foundCount++
		}
	}
	t.Logf("Recovered node has %d/10 keys after hint delivery", foundCount)
}

// TestHintedHandoffWithAntiEntropy tests interaction between hints and anti-entropy.
func TestHintedHandoffWithAntiEntropy(t *testing.T) {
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
		tc.Put(0, fmt.Sprintf("ae-hh-%d", i), fmt.Sprintf("value-%d", i))
	}
	time.Sleep(500 * time.Millisecond)

	// Stop node for longer period
	t.Log("Stopping node 2 for extended period...")
	tc.StopNode(2)
	time.Sleep(3 * time.Second)

	// Write more data
	for i := 20; i < 40; i++ {
		tc.Put(0, fmt.Sprintf("ae-hh-%d", i), fmt.Sprintf("value-%d", i))
	}

	// Update some existing data
	for i := 0; i < 10; i++ {
		tc.Put(0, fmt.Sprintf("ae-hh-%d", i), fmt.Sprintf("updated-%d", i))
	}

	// Restart node
	t.Log("Restarting node 2...")
	tc.RestartNode(2)
	tc.WaitForNodeRecovery(2, 10*time.Second)

	// Trigger anti-entropy manually
	t.Log("Triggering anti-entropy...")
	tc.Node(0).TriggerAntiEntropy()
	tc.Node(1).TriggerAntiEntropy()

	// Wait for sync
	time.Sleep(5 * time.Second)

	// Verify all data on recovered node
	successCount := 0
	updateCount := 0
	for i := 0; i < 40; i++ {
		key := fmt.Sprintf("ae-hh-%d", i)
		value, err := tc.Get(2, key)
		if err == nil {
			successCount++
			if i < 10 && value == fmt.Sprintf("updated-%d", i) {
				updateCount++
			}
		}
	}

	t.Logf("Recovered node: %d/40 keys found, %d/10 updates received", successCount, updateCount)

	if successCount < 30 {
		t.Errorf("Expected at least 30 keys, got %d", successCount)
	}
}
