package storage

import (
	"fmt"
	"testing"
)

func TestBloomFilterBasic(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)

	// Add some keys
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%d", i)
		bf.Add([]byte(key))
	}

	// Check added keys
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%d", i)
		if !bf.Contains([]byte(key)) {
			t.Errorf("key %s should be in bloom filter", key)
		}
	}

	// Check false positive rate
	falsePositives := 0
	for i := 100; i < 1100; i++ {
		key := fmt.Sprintf("key-%d", i)
		if bf.Contains([]byte(key)) {
			falsePositives++
		}
	}

	fpRate := float64(falsePositives) / 1000.0
	if fpRate > 0.05 { // Allow some margin
		t.Errorf("false positive rate too high: %.2f%%", fpRate*100)
	}

	t.Logf("False positive rate: %.2f%% (expected ~1%%)", fpRate*100)
}

func TestBloomFilterSerialize(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)

	for i := 0; i < 100; i++ {
		bf.Add([]byte(fmt.Sprintf("key-%d", i)))
	}

	// Serialize
	data := bf.Serialize()

	// Deserialize
	bf2, err := DeserializeBloomFilter(data)
	if err != nil {
		t.Fatalf("deserialize failed: %v", err)
	}

	// Verify
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key-%d", i))
		if !bf2.Contains(key) {
			t.Errorf("key-%d not found after deserialize", i)
		}
	}
}

func TestSkipListBasic(t *testing.T) {
	sl := NewSkipList()

	// Put entries
	for i := 0; i < 100; i++ {
		entry := &Entry{
			Key:       []byte(fmt.Sprintf("key-%03d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
		sl.Put(entry)
	}

	// Get entries
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		entry := sl.Get(key)
		if entry == nil {
			t.Errorf("key-%03d not found", i)
			continue
		}
		expected := fmt.Sprintf("value-%d", i)
		if string(entry.Value) != expected {
			t.Errorf("wrong value for key-%03d: got %s, want %s", i, entry.Value, expected)
		}
	}
}

func TestSkipListRange(t *testing.T) {
	sl := NewSkipList()

	for i := 0; i < 100; i++ {
		entry := &Entry{
			Key:       []byte(fmt.Sprintf("key-%03d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
		sl.Put(entry)
	}

	// Range query
	entries := sl.Range([]byte("key-020"), []byte("key-030"))
	if len(entries) != 10 {
		t.Errorf("expected 10 entries, got %d", len(entries))
	}
}

func TestSkipListDelete(t *testing.T) {
	sl := NewSkipList()

	entry := &Entry{
		Key:       []byte("key"),
		Value:     []byte("value"),
		Timestamp: 1,
	}
	sl.Put(entry)

	// Verify exists
	if sl.Get([]byte("key")) == nil {
		t.Error("key should exist")
	}

	// Delete
	sl.Delete([]byte("key"), 2)

	// Verify deleted
	if sl.Get([]byte("key")) != nil {
		t.Error("key should be deleted")
	}
}

func TestMemtableBasic(t *testing.T) {
	mem := NewMemtable(1, 64*1024*1024)

	// Put
	err := mem.Put([]byte("key"), []byte("value"), 1)
	if err != nil {
		t.Fatalf("put failed: %v", err)
	}

	// Get
	entry, found := mem.Get([]byte("key"))
	if !found {
		t.Fatal("key not found")
	}
	if string(entry.Value) != "value" {
		t.Errorf("wrong value: %s", entry.Value)
	}
}

func TestMemtableFreeze(t *testing.T) {
	mem := NewMemtable(1, 64*1024*1024)

	mem.Put([]byte("key1"), []byte("value1"), 1)
	mem.Freeze()

	// Should fail after freeze
	err := mem.Put([]byte("key2"), []byte("value2"), 2)
	if err != ErrMemtableFrozen {
		t.Error("should fail with ErrMemtableFrozen")
	}

	// Read should still work
	entry, found := mem.Get([]byte("key1"))
	if !found || string(entry.Value) != "value1" {
		t.Error("read failed after freeze")
	}
}

func BenchmarkSkipListPut(b *testing.B) {
	sl := NewSkipList()

	entries := make([]*Entry, b.N)
	for i := 0; i < b.N; i++ {
		entries[i] = &Entry{
			Key:       []byte(fmt.Sprintf("key-%010d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Put(entries[i])
	}
}

func BenchmarkSkipListGet(b *testing.B) {
	sl := NewSkipList()

	// Pre-populate
	for i := 0; i < 100000; i++ {
		entry := &Entry{
			Key:       []byte(fmt.Sprintf("key-%010d", i)),
			Value:     []byte(fmt.Sprintf("value-%d", i)),
			Timestamp: int64(i),
		}
		sl.Put(entry)
	}

	keys := make([][]byte, 10000)
	for i := 0; i < 10000; i++ {
		keys[i] = []byte(fmt.Sprintf("key-%010d", i*10))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Get(keys[i%10000])
	}
}

func BenchmarkBloomFilterAdd(b *testing.B) {
	bf := NewBloomFilter(uint64(b.N), 0.01)

	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key-%d", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bf.Add(keys[i])
	}
}

func BenchmarkBloomFilterContains(b *testing.B) {
	bf := NewBloomFilter(100000, 0.01)

	for i := 0; i < 100000; i++ {
		bf.Add([]byte(fmt.Sprintf("key-%d", i)))
	}

	keys := make([][]byte, 10000)
	for i := 0; i < 10000; i++ {
		keys[i] = []byte(fmt.Sprintf("key-%d", i*10))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bf.Contains(keys[i%10000])
	}
}
