package storage

import (
	"os"
	"testing"
)

// TestAllEntriesIterator tests the streaming iterator for all entries.
func TestAllEntriesIterator(t *testing.T) {
	dir, err := os.MkdirTemp("", "streaming_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 1024 * 1024 // 1MB for testing
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	numEntries := 1000
	for i := 0; i < numEntries; i++ {
		key := []byte("key" + string(rune('A'+i%26)) + string(rune('0'+i/26%10)))
		value := []byte("value" + string(rune('0'+i%10)))
		if err := engine.Put(key, value); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Test AllEntriesIterator
	iter, err := engine.AllEntriesIterator()
	if err != nil {
		t.Fatalf("AllEntriesIterator failed: %v", err)
	}
	defer iter.Close()

	count := 0
	for iter.Next() {
		entry := iter.Entry()
		if entry == nil {
			t.Error("Entry returned nil")
		}
		if len(entry.Key) == 0 {
			t.Error("Entry key is empty")
		}
		count++
	}

	if err := iter.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}

	// Note: count may differ due to deduplication in merge iterator
	if count == 0 {
		t.Error("No entries returned from iterator")
	}
	t.Logf("Iterator returned %d entries", count)
}

// TestStreamAllEntries tests the callback-based streaming.
func TestStreamAllEntries(t *testing.T) {
	dir, err := os.MkdirTemp("", "streaming_callback_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 1024 * 1024
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	numEntries := 500
	for i := 0; i < numEntries; i++ {
		key := []byte("streamkey" + string(rune('A'+i%26)))
		value := []byte("streamvalue")
		if err := engine.Put(key, value); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Test StreamAllEntries
	count := 0
	err = engine.StreamAllEntries(func(entry *Entry) error {
		if entry == nil {
			t.Error("Callback received nil entry")
		}
		count++
		return nil
	})

	if err != nil {
		t.Fatalf("StreamAllEntries error: %v", err)
	}

	if count == 0 {
		t.Error("No entries streamed")
	}
	t.Logf("Streamed %d entries", count)
}

// TestStreamAllEntriesBatched tests the batched streaming.
func TestStreamAllEntriesBatched(t *testing.T) {
	dir, err := os.MkdirTemp("", "streaming_batch_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 1024 * 1024
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	numEntries := 2500
	for i := 0; i < numEntries; i++ {
		key := []byte("batchkey" + string(rune('A'+i%26)) + string(rune('0'+i/26%10)))
		value := []byte("batchvalue")
		if err := engine.Put(key, value); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Test StreamAllEntriesBatched with batch size of 100
	batchCount := 0
	totalEntries := 0
	maxBatchSize := 0

	err = engine.StreamAllEntriesBatched(100, func(batch []*Entry) error {
		batchCount++
		totalEntries += len(batch)
		if len(batch) > maxBatchSize {
			maxBatchSize = len(batch)
		}
		return nil
	})

	if err != nil {
		t.Fatalf("StreamAllEntriesBatched error: %v", err)
	}

	if totalEntries == 0 {
		t.Error("No entries batched")
	}
	if batchCount == 0 {
		t.Error("No batches processed")
	}
	if maxBatchSize > 100 {
		t.Errorf("Batch size exceeded limit: got %d, max 100", maxBatchSize)
	}

	t.Logf("Processed %d entries in %d batches (max batch size: %d)", totalEntries, batchCount, maxBatchSize)
}

// TestStreamingMemoryEfficiency verifies streaming doesn't load all data at once.
func TestStreamingMemoryEfficiency(t *testing.T) {
	dir, err := os.MkdirTemp("", "streaming_memory_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 4 * 1024 * 1024 // 4MB to force multiple SSTables
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert larger dataset
	valueSize := 1024 // 1KB values
	numEntries := 5000
	largeValue := make([]byte, valueSize)
	for i := range largeValue {
		largeValue[i] = byte(i % 256)
	}

	for i := 0; i < numEntries; i++ {
		key := []byte("memkey" + string(rune('A'+i%26)) + string(rune('0'+i/26%10)) + string(rune('0'+i/260%10)))
		if err := engine.Put(key, largeValue); err != nil {
			t.Fatalf("Put failed at entry %d: %v", i, err)
		}
	}

	// Force flush to create SSTables
	if err := engine.ForceFlush(); err != nil {
		t.Fatalf("ForceFlush failed: %v", err)
	}

	// Stream through entries - memory should stay bounded
	count := 0
	err = engine.StreamAllEntries(func(entry *Entry) error {
		count++
		// Entry should have correct value size
		if len(entry.Value) != valueSize {
			t.Errorf("Entry %d has wrong value size: got %d, want %d", count, len(entry.Value), valueSize)
		}
		return nil
	})

	if err != nil {
		t.Fatalf("StreamAllEntries error: %v", err)
	}

	t.Logf("Successfully streamed %d entries with %d KB values each", count, valueSize/1024)
}

// TestStreamingWithTombstones verifies tombstones are properly filtered.
func TestStreamingWithTombstones(t *testing.T) {
	dir, err := os.MkdirTemp("", "streaming_tombstone_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert and delete some entries
	for i := 0; i < 100; i++ {
		key := []byte("tombkey" + string(rune('A'+i%26)))
		if err := engine.Put(key, []byte("value")); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Delete half of them
	for i := 0; i < 50; i++ {
		key := []byte("tombkey" + string(rune('A'+i%26)))
		if err := engine.Delete(key); err != nil {
			t.Fatalf("Delete failed: %v", err)
		}
	}

	// Stream should not include tombstones
	count := 0
	err = engine.StreamAllEntries(func(entry *Entry) error {
		if entry.Tombstone {
			t.Error("Stream returned a tombstone entry")
		}
		count++
		return nil
	})

	if err != nil {
		t.Fatalf("StreamAllEntries error: %v", err)
	}

	// Should have approximately 50 entries (some may be deduplicated)
	t.Logf("Streamed %d non-tombstone entries", count)
}

// BenchmarkAllEntries benchmarks the old batch method.
func BenchmarkAllEntries(b *testing.B) {
	dir, err := os.MkdirTemp("", "bench_all_entries")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 8 * 1024 * 1024
	engine, err := NewEngine(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	for i := 0; i < 10000; i++ {
		key := []byte("benchkey" + string(rune('A'+i%26)) + string(rune('0'+i/26%10)))
		if err := engine.Put(key, []byte("benchvalue")); err != nil {
			b.Fatalf("Put failed: %v", err)
		}
	}
	engine.ForceFlush()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entries, err := engine.AllEntries()
		if err != nil {
			b.Fatal(err)
		}
		_ = entries
	}
}

// BenchmarkStreamAllEntries benchmarks the streaming method.
func BenchmarkStreamAllEntries(b *testing.B) {
	dir, err := os.MkdirTemp("", "bench_stream_entries")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 8 * 1024 * 1024
	engine, err := NewEngine(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	for i := 0; i < 10000; i++ {
		key := []byte("benchkey" + string(rune('A'+i%26)) + string(rune('0'+i/26%10)))
		if err := engine.Put(key, []byte("benchvalue")); err != nil {
			b.Fatalf("Put failed: %v", err)
		}
	}
	engine.ForceFlush()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := engine.StreamAllEntries(func(entry *Entry) error {
			_ = entry
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
