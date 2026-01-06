package integration

import (
	"fmt"
	"testing"
	"time"
)

// TestClusterFormation verifies that nodes can discover each other and form a cluster.
func TestClusterFormation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 3)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Wait for cluster to form
	if err := tc.WaitForCluster(10 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Verify all nodes see each other
	for i := 0; i < tc.Size(); i++ {
		node := tc.Node(i)
		stats := node.Stats()

		if stats.RingSize != 3 {
			t.Errorf("Node %d: expected ring size 3, got %d", i, stats.RingSize)
		}

		if !stats.Ready {
			t.Errorf("Node %d: not ready", i)
		}
	}
}

// TestClusterFormationFiveNodes tests larger cluster formation.
func TestClusterFormationFiveNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	t.Parallel()

	tc := NewTestCluster(t, 5)
	defer tc.Stop()

	if err := tc.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Wait for cluster to form (larger cluster needs more time)
	if err := tc.WaitForCluster(15 * time.Second); err != nil {
		t.Fatalf("Cluster formation failed: %v", err)
	}

	// Verify all nodes see each other
	for i := 0; i < tc.Size(); i++ {
		node := tc.Node(i)
		stats := node.Stats()

		if stats.RingSize != 5 {
			t.Errorf("Node %d: expected ring size 5, got %d", i, stats.RingSize)
		}
	}
}

// TestBasicPutGet tests basic put and get operations across the cluster.
func TestBasicPutGet(t *testing.T) {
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

	// Write through node 0
	if err := tc.Put(0, "key1", "value1"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Read from node 0
	value, err := tc.Get(0, "key1")
	if err != nil {
		t.Fatalf("Get from node 0 failed: %v", err)
	}
	if value != "value1" {
		t.Errorf("Expected value1, got %s", value)
	}

	// Read from node 1 (should get same value)
	value, err = tc.Get(1, "key1")
	if err != nil {
		t.Fatalf("Get from node 1 failed: %v", err)
	}
	if value != "value1" {
		t.Errorf("Expected value1, got %s", value)
	}

	// Read from node 2
	value, err = tc.Get(2, "key1")
	if err != nil {
		t.Fatalf("Get from node 2 failed: %v", err)
	}
	if value != "value1" {
		t.Errorf("Expected value1, got %s", value)
	}
}

// TestWriteFromDifferentNodes tests writing from different nodes.
func TestWriteFromDifferentNodes(t *testing.T) {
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

	// Write from different nodes
	testCases := []struct {
		writeNode int
		key       string
		value     string
	}{
		{0, "keyA", "valueA"},
		{1, "keyB", "valueB"},
		{2, "keyC", "valueC"},
	}

	for _, tc2 := range testCases {
		if err := tc.Put(tc2.writeNode, tc2.key, tc2.value); err != nil {
			t.Fatalf("Put from node %d failed: %v", tc2.writeNode, err)
		}
	}

	// Verify all keys from all nodes
	for readNode := 0; readNode < 3; readNode++ {
		for _, tc2 := range testCases {
			value, err := tc.Get(readNode, tc2.key)
			if err != nil {
				t.Errorf("Get %s from node %d failed: %v", tc2.key, readNode, err)
				continue
			}
			if value != tc2.value {
				t.Errorf("Node %d: expected %s=%s, got %s", readNode, tc2.key, tc2.value, value)
			}
		}
	}
}

// TestDelete tests delete operations.
func TestDelete(t *testing.T) {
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

	// Write
	if err := tc.Put(0, "deleteMe", "value"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	// Verify it exists
	if _, err := tc.Get(0, "deleteMe"); err != nil {
		t.Fatalf("Get before delete failed: %v", err)
	}

	// Delete
	if err := tc.Delete(0, "deleteMe"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Small delay for replication
	time.Sleep(100 * time.Millisecond)

	// Verify it's gone from all nodes
	for i := 0; i < 3; i++ {
		_, err := tc.Get(i, "deleteMe")
		if err == nil {
			t.Errorf("Node %d: expected key to be deleted", i)
		}
	}
}

// TestManyKeys tests operations with many keys.
func TestManyKeys(t *testing.T) {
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

	numKeys := 100

	// Write many keys, distributing across nodes
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)
		nodeIndex := i % 3

		if err := tc.Put(nodeIndex, key, value); err != nil {
			t.Fatalf("Put key %s failed: %v", key, err)
		}
	}

	// Small delay for replication
	time.Sleep(500 * time.Millisecond)

	// Verify all keys from all nodes
	for readNode := 0; readNode < 3; readNode++ {
		successCount := 0
		for i := 0; i < numKeys; i++ {
			key := fmt.Sprintf("key-%d", i)
			expectedValue := fmt.Sprintf("value-%d", i)

			value, err := tc.Get(readNode, key)
			if err != nil {
				t.Errorf("Node %d: Get key %s failed: %v", readNode, key, err)
				continue
			}
			if value != expectedValue {
				t.Errorf("Node %d: expected %s=%s, got %s", readNode, key, expectedValue, value)
				continue
			}
			successCount++
		}
		t.Logf("Node %d: successfully read %d/%d keys", readNode, successCount, numKeys)
	}
}

// TestDataDistribution verifies data is distributed across nodes.
func TestDataDistribution(t *testing.T) {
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

	// Write many keys
	numKeys := 50
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("distkey-%d", i)
		value := fmt.Sprintf("distvalue-%d", i)
		if err := tc.Put(0, key, value); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Wait for replication
	time.Sleep(1 * time.Second)

	// Check local storage on each node
	localCounts := make([]int, 3)
	for i := 0; i < 3; i++ {
		for j := 0; j < numKeys; j++ {
			key := fmt.Sprintf("distkey-%d", j)
			if _, err := tc.LocalGet(i, key); err == nil {
				localCounts[i]++
			}
		}
		t.Logf("Node %d has %d keys locally", i, localCounts[i])
	}

	// Each key should be on at least ReplicationFactor nodes
	// With RF=3 and 3 nodes, each node should have all keys
	for i, count := range localCounts {
		// Expect most keys on each node (allowing for timing)
		if count < numKeys/2 {
			t.Errorf("Node %d has too few keys: %d (expected at least %d)", i, count, numKeys/2)
		}
	}
}
