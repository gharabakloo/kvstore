package antientropy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"
)

func TestMerkleTreeBasic(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	tree := NewMerkleTree(cfg)

	// Initial root should be zero
	root := tree.RootHash()
	if !root.IsZero() {
		t.Error("initial root should be zero")
	}

	// Add some entries
	entries := []KeyValue{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2},
		{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3},
	}
	tree.Update(entries)

	// Root should not be zero now
	root = tree.RootHash()
	if root.IsZero() {
		t.Error("root should not be zero after update")
	}
}

func TestMerkleTreeDeterministic(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	tree1 := NewMerkleTree(cfg)
	tree2 := NewMerkleTree(cfg)

	entries := []KeyValue{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2},
	}

	tree1.Update(entries)
	tree2.Update(entries)

	if !tree1.RootHash().Equal(tree2.RootHash()) {
		t.Error("same entries should produce same root hash")
	}
}

func TestMerkleTreeDifference(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	tree1 := NewMerkleTree(cfg)
	tree2 := NewMerkleTree(cfg)

	// Same base entries
	base := []KeyValue{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2},
	}
	tree1.Update(base)
	tree2.Update(base)

	// Same content - no differences
	diffs := tree1.Difference(tree2)
	if len(diffs) != 0 {
		t.Errorf("expected no differences, got %d", len(diffs))
	}

	// Add different entry to tree2
	tree2.Update([]KeyValue{
		{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3},
	})

	// Should find difference now
	diffs = tree1.Difference(tree2)
	if len(diffs) == 0 {
		t.Error("expected differences after update")
	}
}

func TestMerkleTreeSerialize(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 64}
	tree := NewMerkleTree(cfg)

	entries := make([]KeyValue, 100)
	for i := 0; i < 100; i++ {
		entries[i] = KeyValue{
			Key:       []byte(fmt.Sprintf("key-%d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
	}
	tree.Update(entries)

	// Serialize
	data := tree.Serialize()

	// Deserialize
	tree2, err := Deserialize(data)
	if err != nil {
		t.Fatalf("deserialize failed: %v", err)
	}

	// Compare root hashes
	if !tree.RootHash().Equal(tree2.RootHash()) {
		t.Error("root hash mismatch after serialize/deserialize")
	}
}

func TestMerkleTreeStats(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 64}
	tree := NewMerkleTree(cfg)

	stats := tree.Stats()
	if stats.Buckets != 64 {
		t.Errorf("expected 64 buckets, got %d", stats.Buckets)
	}
	if stats.NonEmptyLeaves != 0 {
		t.Errorf("expected 0 non-empty leaves, got %d", stats.NonEmptyLeaves)
	}

	// Add entries
	entries := make([]KeyValue, 100)
	for i := 0; i < 100; i++ {
		entries[i] = KeyValue{
			Key:       []byte(fmt.Sprintf("key-%d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
	}
	tree.Update(entries)

	stats = tree.Stats()
	if stats.NonEmptyLeaves == 0 {
		t.Error("expected some non-empty leaves after update")
	}
}

func TestMerkleTreePowerOf2(t *testing.T) {
	tests := []struct {
		input    int
		expected int
	}{
		{1, 1},
		{2, 2},
		{3, 4},
		{5, 8},
		{7, 8},
		{9, 16},
		{100, 128},
		{1000, 1024},
	}

	for _, tc := range tests {
		result := nextPowerOf2(tc.input)
		if result != tc.expected {
			t.Errorf("nextPowerOf2(%d) = %d, want %d", tc.input, result, tc.expected)
		}
	}
}

func TestHashEquality(t *testing.T) {
	h1 := Hash{}
	h2 := Hash{}

	if !h1.Equal(h2) {
		t.Error("zero hashes should be equal")
	}

	h1[0] = 1
	if h1.Equal(h2) {
		t.Error("different hashes should not be equal")
	}
}

func BenchmarkMerkleTreeUpdate(b *testing.B) {
	cfg := MerkleTreeConfig{Buckets: 1024}
	tree := NewMerkleTree(cfg)

	entries := make([]KeyValue, 100)
	for i := 0; i < 100; i++ {
		key := make([]byte, 32)
		rand.Read(key)
		value := make([]byte, 100)
		rand.Read(value)
		entries[i] = KeyValue{
			Key:       key,
			Value:     value,
			Timestamp: int64(i),
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree.Update(entries)
	}
}

func BenchmarkMerkleTreeDifference(b *testing.B) {
	cfg := MerkleTreeConfig{Buckets: 1024}
	tree1 := NewMerkleTree(cfg)
	tree2 := NewMerkleTree(cfg)

	entries := make([]KeyValue, 1000)
	for i := 0; i < 1000; i++ {
		key := make([]byte, 32)
		rand.Read(key)
		value := make([]byte, 100)
		rand.Read(value)
		entries[i] = KeyValue{
			Key:       key,
			Value:     value,
			Timestamp: int64(i),
		}
	}

	tree1.Update(entries)
	tree2.Update(entries[:900]) // Different content

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree1.Difference(tree2)
	}
}

// ============================================================================
// Incremental Update Tests
// ============================================================================

// mockDataSource implements DataSource for testing.
type mockDataSource struct {
	entries map[string]KeyValue // key -> entry
	buckets int
}

func newMockDataSource(buckets int) *mockDataSource {
	return &mockDataSource{
		entries: make(map[string]KeyValue),
		buckets: buckets,
	}
}

func (m *mockDataSource) Put(kv KeyValue) {
	m.entries[string(kv.Key)] = kv
}

func (m *mockDataSource) Delete(key []byte) {
	delete(m.entries, string(key))
}

func (m *mockDataSource) GetAllEntries() []KeyValue {
	result := make([]KeyValue, 0, len(m.entries))
	for _, e := range m.entries {
		result = append(result, e)
	}
	return result
}

func (m *mockDataSource) GetEntriesInBucket(bucket int, buckets int) []KeyValue {
	var result []KeyValue
	for _, e := range m.entries {
		// Use same bucket calculation as MerkleTree
		h := sha256.Sum256(e.Key)
		b := int(binary.BigEndian.Uint32(h[:4])) % buckets
		if b == bucket {
			result = append(result, e)
		}
	}
	return result
}

func TestAntiEntropyUpdateKey_IncrementalCorrectness(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	// Add initial entries to data source
	initialEntries := []KeyValue{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2},
		{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3},
		{Key: []byte("key4"), Value: []byte("value4"), Timestamp: 4},
		{Key: []byte("key5"), Value: []byte("value5"), Timestamp: 5},
	}
	for _, e := range initialEntries {
		ds.Put(e)
	}

	// Create anti-entropy with full rebuild
	ae := NewAntiEntropy(cfg, ds, nil)
	initialRootHash := ae.RootHash()

	// Add a new key to data source
	newKey := KeyValue{Key: []byte("key6"), Value: []byte("value6"), Timestamp: 6}
	ds.Put(newKey)

	// Update incrementally
	ae.UpdateKey(newKey)
	incrementalHash := ae.RootHash()

	// Create fresh anti-entropy and rebuild from scratch
	ae2 := NewAntiEntropy(cfg, ds, nil)
	rebuildHash := ae2.RootHash()

	// The incremental update should produce the same hash as a full rebuild
	if !incrementalHash.Equal(rebuildHash) {
		t.Errorf("incremental update hash mismatch:\n  incremental: %s\n  rebuild:     %s",
			incrementalHash.String(), rebuildHash.String())
	}

	// Hash should have changed from initial
	if initialRootHash.Equal(incrementalHash) {
		t.Error("hash should have changed after adding new key")
	}
}

func TestAntiEntropyUpdateKey_ExistingKeyUpdate(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	// Add initial entries
	initialEntries := []KeyValue{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2},
		{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3},
	}
	for _, e := range initialEntries {
		ds.Put(e)
	}

	ae := NewAntiEntropy(cfg, ds, nil)

	// Update existing key with new value
	updatedKey := KeyValue{Key: []byte("key2"), Value: []byte("updated_value2"), Timestamp: 10}
	ds.Put(updatedKey)
	ae.UpdateKey(updatedKey)

	incrementalHash := ae.RootHash()

	// Rebuild from scratch
	ae2 := NewAntiEntropy(cfg, ds, nil)
	rebuildHash := ae2.RootHash()

	if !incrementalHash.Equal(rebuildHash) {
		t.Errorf("incremental update of existing key mismatch:\n  incremental: %s\n  rebuild:     %s",
			incrementalHash.String(), rebuildHash.String())
	}
}

func TestAntiEntropyUpdateKeys_BatchUpdate(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	// Add initial entries
	for i := 0; i < 10; i++ {
		ds.Put(KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}

	ae := NewAntiEntropy(cfg, ds, nil)

	// Batch update: some new, some existing
	batchUpdates := []KeyValue{
		{Key: []byte("key5"), Value: []byte("updated5"), Timestamp: 100},   // existing
		{Key: []byte("key10"), Value: []byte("value10"), Timestamp: 10},    // new
		{Key: []byte("key11"), Value: []byte("value11"), Timestamp: 11},    // new
		{Key: []byte("key3"), Value: []byte("updated3"), Timestamp: 100},   // existing
	}

	for _, kv := range batchUpdates {
		ds.Put(kv)
	}

	ae.UpdateKeys(batchUpdates)
	incrementalHash := ae.RootHash()

	// Rebuild from scratch
	ae2 := NewAntiEntropy(cfg, ds, nil)
	rebuildHash := ae2.RootHash()

	if !incrementalHash.Equal(rebuildHash) {
		t.Errorf("batch incremental update mismatch:\n  incremental: %s\n  rebuild:     %s",
			incrementalHash.String(), rebuildHash.String())
	}
}

func TestAntiEntropyDeleteKey(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	// Add initial entries
	for i := 0; i < 5; i++ {
		ds.Put(KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}

	ae := NewAntiEntropy(cfg, ds, nil)
	initialHash := ae.RootHash()

	// Delete a key
	ds.Delete([]byte("key2"))
	ae.DeleteKey([]byte("key2"))

	deleteHash := ae.RootHash()

	// Hash should change
	if initialHash.Equal(deleteHash) {
		t.Error("hash should change after delete")
	}

	// Rebuild from scratch
	ae2 := NewAntiEntropy(cfg, ds, nil)
	rebuildHash := ae2.RootHash()

	if !deleteHash.Equal(rebuildHash) {
		t.Errorf("delete key mismatch:\n  after delete: %s\n  rebuild:      %s",
			deleteHash.String(), rebuildHash.String())
	}
}

func TestAntiEntropyUpdateKey_TimestampConflict(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	// Add initial entry
	ds.Put(KeyValue{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 100})

	ae := NewAntiEntropy(cfg, ds, nil)
	initialHash := ae.RootHash()

	// Try to update with older timestamp - should be ignored in tree
	// (but note: data source still gets updated, this tests tree logic)
	olderUpdate := KeyValue{Key: []byte("key1"), Value: []byte("old_value"), Timestamp: 50}

	// Don't update data source with older value - this simulates the merge logic
	// The UpdateKey should prefer the higher timestamp from data source
	ae.UpdateKey(olderUpdate)

	afterUpdate := ae.RootHash()

	// Hash should remain the same since older update should be ignored
	if !initialHash.Equal(afterUpdate) {
		t.Errorf("older timestamp should be ignored:\n  initial: %s\n  after:   %s",
			initialHash.String(), afterUpdate.String())
	}
}

func TestAntiEntropyUpdateKeys_EmptyBatch(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 16}
	ds := newMockDataSource(16)

	ds.Put(KeyValue{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1})

	ae := NewAntiEntropy(cfg, ds, nil)
	initialHash := ae.RootHash()

	// Empty batch should be no-op
	ae.UpdateKeys([]KeyValue{})

	afterUpdate := ae.RootHash()

	if !initialHash.Equal(afterUpdate) {
		t.Error("empty batch should not change hash")
	}
}

func TestAntiEntropyUpdateKey_MultipleUpdatesToSameBucket(t *testing.T) {
	cfg := MerkleTreeConfig{Buckets: 4} // Small bucket count to increase collision chance
	ds := newMockDataSource(4)

	// Add many entries - some will land in same bucket
	for i := 0; i < 20; i++ {
		ds.Put(KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}

	ae := NewAntiEntropy(cfg, ds, nil)

	// Update multiple keys that likely share buckets
	for i := 20; i < 30; i++ {
		kv := KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		}
		ds.Put(kv)
		ae.UpdateKey(kv)
	}

	incrementalHash := ae.RootHash()

	// Rebuild from scratch
	ae2 := NewAntiEntropy(cfg, ds, nil)
	rebuildHash := ae2.RootHash()

	if !incrementalHash.Equal(rebuildHash) {
		t.Errorf("multiple updates to same bucket mismatch:\n  incremental: %s\n  rebuild:     %s",
			incrementalHash.String(), rebuildHash.String())
	}
}

func BenchmarkAntiEntropyUpdateKey(b *testing.B) {
	cfg := MerkleTreeConfig{Buckets: 1024}
	ds := newMockDataSource(1024)

	// Pre-populate with entries
	for i := 0; i < 10000; i++ {
		ds.Put(KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}

	ae := NewAntiEntropy(cfg, ds, nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		kv := KeyValue{
			Key:       []byte(fmt.Sprintf("newkey%d", i)),
			Value:     []byte(fmt.Sprintf("newvalue%d", i)),
			Timestamp: int64(i + 10000),
		}
		ds.Put(kv)
		ae.UpdateKey(kv)
	}
}

func BenchmarkAntiEntropyRebuild(b *testing.B) {
	cfg := MerkleTreeConfig{Buckets: 1024}
	ds := newMockDataSource(1024)

	// Pre-populate with entries
	for i := 0; i < 10000; i++ {
		ds.Put(KeyValue{
			Key:       []byte(fmt.Sprintf("key%d", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}

	ae := NewAntiEntropy(cfg, ds, nil)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ae.Rebuild()
	}
}
