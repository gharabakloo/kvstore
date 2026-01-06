package hintedhandoff

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHintStoreBasic(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour, // Don't persist during test
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Store hint
	err = store.Store("node-2", []byte("key1"), []byte("value1"), 12345, 0)
	if err != nil {
		t.Fatalf("failed to store hint: %v", err)
	}

	// Get hints
	hints := store.GetHintsForNode("node-2")
	if len(hints) != 1 {
		t.Errorf("expected 1 hint, got %d", len(hints))
	}

	if string(hints[0].Key) != "key1" {
		t.Errorf("wrong key: %s", hints[0].Key)
	}
	if string(hints[0].Value) != "value1" {
		t.Errorf("wrong value: %s", hints[0].Value)
	}
}

func TestHintStoreMaxHints(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 10,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Store max hints
	for i := 0; i < 10; i++ {
		err = store.Store("node-2", []byte("key"), []byte("value"), int64(i), 0)
		if err != nil {
			t.Fatalf("failed to store hint %d: %v", i, err)
		}
	}

	// Next should fail
	err = store.Store("node-2", []byte("key"), []byte("value"), 10, 0)
	if err != ErrMaxHintsReached {
		t.Errorf("expected ErrMaxHintsReached, got %v", err)
	}
}

func TestHintStoreRemove(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Store hints
	store.Store("node-2", []byte("key1"), []byte("value1"), 1, 0)
	store.Store("node-2", []byte("key2"), []byte("value2"), 2, 0)

	// Get first hint ID
	hints := store.GetHintsForNode("node-2")
	if len(hints) != 2 {
		t.Fatalf("expected 2 hints, got %d", len(hints))
	}

	// Remove first hint
	store.Remove(hints[0].ID)

	// Should have 1 hint left
	hints = store.GetHintsForNode("node-2")
	if len(hints) != 1 {
		t.Errorf("expected 1 hint after removal, got %d", len(hints))
	}
}

func TestHintStoreRemoveForNode(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Store hints for multiple nodes
	store.Store("node-2", []byte("key1"), []byte("value1"), 1, 0)
	store.Store("node-2", []byte("key2"), []byte("value2"), 2, 0)
	store.Store("node-3", []byte("key3"), []byte("value3"), 3, 0)

	// Remove all hints for node-2
	count := store.RemoveForNode("node-2")
	if count != 2 {
		t.Errorf("expected 2 removed, got %d", count)
	}

	// Verify node-2 has no hints
	hints := store.GetHintsForNode("node-2")
	if len(hints) != 0 {
		t.Errorf("expected 0 hints for node-2, got %d", len(hints))
	}

	// Verify node-3 still has hints
	hints = store.GetHintsForNode("node-3")
	if len(hints) != 1 {
		t.Errorf("expected 1 hint for node-3, got %d", len(hints))
	}
}

func TestHintStorePersistence(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 100 * time.Millisecond,
	}

	// Create and populate store
	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}

	store.Store("node-2", []byte("key1"), []byte("value1"), 1, 0)
	store.Store("node-2", []byte("key2"), []byte("value2"), 2, 0)

	// Wait for persistence
	time.Sleep(200 * time.Millisecond)
	store.Close()

	// Verify file exists
	path := filepath.Join(dir, "hints.dat")
	if _, err := os.Stat(path); os.IsNotExist(err) {
		t.Fatal("hints.dat not created")
	}

	// Reopen store
	store2, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to reopen hint store: %v", err)
	}
	defer store2.Close()

	// Verify hints loaded
	hints := store2.GetHintsForNode("node-2")
	if len(hints) != 2 {
		t.Errorf("expected 2 hints after reload, got %d", len(hints))
	}
}

func TestHintStoreStats(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Store hints
	store.Store("node-2", []byte("key1"), []byte("value1"), 1, 0)
	store.Store("node-2", []byte("key2"), []byte("value2"), 2, 0)
	store.Store("node-3", []byte("key3"), []byte("value3"), 3, 0)

	stats := store.Stats()

	if stats.TotalHints != 3 {
		t.Errorf("expected 3 total hints, got %d", stats.TotalHints)
	}
	if stats.NodeCount != 2 {
		t.Errorf("expected 2 nodes, got %d", stats.NodeCount)
	}
	if stats.HintsByNode["node-2"] != 2 {
		t.Errorf("expected 2 hints for node-2, got %d", stats.HintsByNode["node-2"])
	}
}

func TestHintExpiration(t *testing.T) {
	// Create hint with very short retention
	hint := &Hint{
		ID:        1,
		CreatedAt: time.Now().Add(-2 * time.Hour).UnixNano(),
	}

	// Check expiration
	if !hint.IsExpired(1 * time.Hour) {
		t.Error("hint should be expired")
	}
	if hint.IsExpired(3 * time.Hour) {
		t.Error("hint should not be expired with longer retention")
	}
}

func TestHintedHandoffDelivery(t *testing.T) {
	dir := t.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		t.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	// Track delivered hints
	delivered := make(map[uint64]bool)
	deliveryFunc := func(nodeID string, hint *Hint) error {
		delivered[hint.ID] = true
		return nil
	}

	// Create handoff manager
	handoff := NewHintedHandoff(HintedHandoffConfig{
		Store:        store,
		DeliveryFunc: deliveryFunc,
		Interval:     100 * time.Millisecond,
		MaxAttempts:  3,
	})

	// Store some hints
	store.Store("node-2", []byte("key1"), []byte("value1"), 1, 0)
	store.Store("node-2", []byte("key2"), []byte("value2"), 2, 0)

	hints := store.GetHintsForNode("node-2")

	// Start handoff
	handoff.Start()
	defer handoff.Stop()

	// Wait for delivery
	time.Sleep(300 * time.Millisecond)

	// Verify hints were delivered
	for _, hint := range hints {
		if !delivered[hint.ID] {
			t.Errorf("hint %d was not delivered", hint.ID)
		}
	}

	// Verify hints were removed from store
	remaining := store.GetHintsForNode("node-2")
	if len(remaining) != 0 {
		t.Errorf("expected 0 hints remaining, got %d", len(remaining))
	}
}

func BenchmarkHintStore(b *testing.B) {
	dir := b.TempDir()
	
	cfg := HintStoreConfig{
		Dir:             dir,
		MaxHintsPerNode: 100000,
		Retention:       1 * time.Hour,
		PersistInterval: 1 * time.Hour,
	}

	store, err := NewHintStore(cfg)
	if err != nil {
		b.Fatalf("failed to create hint store: %v", err)
	}
	defer store.Close()

	key := []byte("test-key")
	value := []byte("test-value")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Store("node-2", key, value, int64(i), 0)
	}
}
