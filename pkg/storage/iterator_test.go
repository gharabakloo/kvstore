package storage

import (
	"bytes"
	"fmt"
	"os"
	"testing"
)

func TestRangeQuery(t *testing.T) {
	// Create temp directory
	dir, err := os.MkdirTemp("", "range_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	// Create engine
	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 1024 * 1024 // 1MB to avoid flushing
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	testData := []struct {
		key   string
		value string
	}{
		{"apple", "fruit"},
		{"banana", "fruit"},
		{"carrot", "vegetable"},
		{"date", "fruit"},
		{"eggplant", "vegetable"},
		{"fig", "fruit"},
		{"grape", "fruit"},
	}

	for _, td := range testData {
		if err := engine.Put([]byte(td.key), []byte(td.value)); err != nil {
			t.Fatalf("Put(%s) failed: %v", td.key, err)
		}
	}

	t.Run("FullRange", func(t *testing.T) {
		entries, err := engine.Range(nil, nil)
		if err != nil {
			t.Fatalf("Range(nil, nil) failed: %v", err)
		}
		if len(entries) != len(testData) {
			t.Errorf("Expected %d entries, got %d", len(testData), len(entries))
		}
		// Verify sorted order
		for i := 1; i < len(entries); i++ {
			if bytes.Compare(entries[i-1].Key, entries[i].Key) >= 0 {
				t.Errorf("Entries not sorted: %s >= %s", entries[i-1].Key, entries[i].Key)
			}
		}
	})

	t.Run("RangeWithBounds", func(t *testing.T) {
		// Range from "banana" to "fig" (exclusive)
		entries, err := engine.Range([]byte("banana"), []byte("fig"))
		if err != nil {
			t.Fatalf("Range failed: %v", err)
		}

		expected := []string{"banana", "carrot", "date", "eggplant"}
		if len(entries) != len(expected) {
			t.Errorf("Expected %d entries, got %d", len(expected), len(entries))
		}

		for i, exp := range expected {
			if i >= len(entries) {
				break
			}
			if string(entries[i].Key) != exp {
				t.Errorf("Entry %d: expected %s, got %s", i, exp, entries[i].Key)
			}
		}
	})

	t.Run("RangeWithLimit", func(t *testing.T) {
		entries, err := engine.RangeWithOptions(RangeOptions{
			Start: []byte("a"),
			End:   []byte("z"),
			Limit: 3,
		})
		if err != nil {
			t.Fatalf("RangeWithOptions failed: %v", err)
		}
		if len(entries) != 3 {
			t.Errorf("Expected 3 entries, got %d", len(entries))
		}
	})

	t.Run("Scan", func(t *testing.T) {
		result, err := engine.Scan(RangeOptions{
			Start: []byte("a"),
			End:   []byte("z"),
			Limit: 3,
		})
		if err != nil {
			t.Fatalf("Scan failed: %v", err)
		}
		if result.Count != 3 {
			t.Errorf("Expected count=3, got %d", result.Count)
		}
		if !result.HasMore {
			t.Error("Expected HasMore=true")
		}
		if result.NextCursor == nil {
			t.Error("Expected NextCursor to be set")
		}
	})

	t.Run("EmptyRange", func(t *testing.T) {
		entries, err := engine.Range([]byte("zzz"), []byte("zzzz"))
		if err != nil {
			t.Fatalf("Range failed: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("Expected 0 entries, got %d", len(entries))
		}
	})
}

func TestPrefixQuery(t *testing.T) {
	dir, err := os.MkdirTemp("", "prefix_test")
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

	// Insert test data with prefixes
	testData := []string{
		"user:1:name",
		"user:1:email",
		"user:2:name",
		"user:2:email",
		"product:1:title",
		"product:2:title",
		"order:1:status",
	}

	for _, key := range testData {
		if err := engine.Put([]byte(key), []byte("value")); err != nil {
			t.Fatalf("Put(%s) failed: %v", key, err)
		}
	}

	t.Run("PrefixUser", func(t *testing.T) {
		entries, err := engine.Prefix([]byte("user:"))
		if err != nil {
			t.Fatalf("Prefix failed: %v", err)
		}
		if len(entries) != 4 {
			t.Errorf("Expected 4 entries, got %d", len(entries))
		}
		for _, entry := range entries {
			if !bytes.HasPrefix(entry.Key, []byte("user:")) {
				t.Errorf("Entry %s doesn't have prefix 'user:'", entry.Key)
			}
		}
	})

	t.Run("PrefixProduct", func(t *testing.T) {
		entries, err := engine.Prefix([]byte("product:"))
		if err != nil {
			t.Fatalf("Prefix failed: %v", err)
		}
		if len(entries) != 2 {
			t.Errorf("Expected 2 entries, got %d", len(entries))
		}
	})

	t.Run("PrefixWithLimit", func(t *testing.T) {
		entries, err := engine.PrefixWithOptions(PrefixOptions{
			Prefix: []byte("user:"),
			Limit:  2,
		})
		if err != nil {
			t.Fatalf("PrefixWithOptions failed: %v", err)
		}
		if len(entries) != 2 {
			t.Errorf("Expected 2 entries, got %d", len(entries))
		}
	})

	t.Run("PrefixScan", func(t *testing.T) {
		result, err := engine.PrefixScan(PrefixOptions{
			Prefix: []byte("user:"),
			Limit:  2,
		})
		if err != nil {
			t.Fatalf("PrefixScan failed: %v", err)
		}
		if result.Count != 2 {
			t.Errorf("Expected count=2, got %d", result.Count)
		}
		if !result.HasMore {
			t.Error("Expected HasMore=true")
		}
	})

	t.Run("NonExistentPrefix", func(t *testing.T) {
		entries, err := engine.Prefix([]byte("nonexistent:"))
		if err != nil {
			t.Fatalf("Prefix failed: %v", err)
		}
		if len(entries) != 0 {
			t.Errorf("Expected 0 entries, got %d", len(entries))
		}
	})
}

func TestMergeIterator(t *testing.T) {
	dir, err := os.MkdirTemp("", "merge_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 500 // Small to force flush
	engine, err := NewEngine(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Insert data across multiple memtables/SSTables
	// First batch
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key%02d", i)
		if err := engine.Put([]byte(key), []byte("value1")); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Force flush
	engine.ForceFlush()

	// Second batch - some updates, some new
	for i := 5; i < 15; i++ {
		key := fmt.Sprintf("key%02d", i)
		if err := engine.Put([]byte(key), []byte("value2")); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Force flush again
	engine.ForceFlush()

	// Third batch - more updates
	for i := 10; i < 20; i++ {
		key := fmt.Sprintf("key%02d", i)
		if err := engine.Put([]byte(key), []byte("value3")); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	t.Run("MergedRange", func(t *testing.T) {
		entries, err := engine.Range(nil, nil)
		if err != nil {
			t.Fatalf("Range failed: %v", err)
		}

		// Should have 20 unique keys
		if len(entries) != 20 {
			t.Errorf("Expected 20 entries, got %d", len(entries))
		}

		// Verify sorted and unique
		seen := make(map[string]bool)
		for i := 0; i < len(entries); i++ {
			key := string(entries[i].Key)
			if seen[key] {
				t.Errorf("Duplicate key: %s", key)
			}
			seen[key] = true

			if i > 0 {
				if bytes.Compare(entries[i-1].Key, entries[i].Key) >= 0 {
					t.Errorf("Not sorted: %s >= %s", entries[i-1].Key, entries[i].Key)
				}
			}
		}
	})

	t.Run("LatestValue", func(t *testing.T) {
		entries, err := engine.Range(nil, nil)
		if err != nil {
			t.Fatalf("Range failed: %v", err)
		}

		// Keys 0-4 should have value1
		// Keys 5-9 should have value2 (updated from value1)
		// Keys 10-14 should have value3 (updated from value2)
		// Keys 15-19 should have value3
		for _, entry := range entries {
			key := string(entry.Key)
			value := string(entry.Value)

			var keyNum int
			fmt.Sscanf(key, "key%d", &keyNum)

			var expectedValue string
			switch {
			case keyNum < 5:
				expectedValue = "value1"
			case keyNum < 10:
				expectedValue = "value2"
			default:
				expectedValue = "value3"
			}

			if value != expectedValue {
				t.Errorf("Key %s: expected %s, got %s", key, expectedValue, value)
			}
		}
	})
}

func TestRangeWithTombstones(t *testing.T) {
	dir, err := os.MkdirTemp("", "tombstone_test")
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

	// Insert data
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key%02d", i)
		if err := engine.Put([]byte(key), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}

	// Delete some keys
	for i := 3; i < 7; i++ {
		key := fmt.Sprintf("key%02d", i)
		if err := engine.Delete([]byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	entries, err := engine.Range(nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Should have 6 entries (0-2, 7-9)
	if len(entries) != 6 {
		t.Errorf("Expected 6 entries, got %d", len(entries))
	}

	// Verify deleted keys are not present
	for _, entry := range entries {
		key := string(entry.Key)
		var keyNum int
		fmt.Sscanf(key, "key%d", &keyNum)
		if keyNum >= 3 && keyNum < 7 {
			t.Errorf("Deleted key %s should not be in results", key)
		}
	}
}

func TestIteratorInterface(t *testing.T) {
	dir, err := os.MkdirTemp("", "iterator_test")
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

	// Insert test data
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		if err := engine.Put([]byte(key), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("RangeIterator", func(t *testing.T) {
		iter, err := engine.NewRangeIterator([]byte("key050"), []byte("key060"))
		if err != nil {
			t.Fatal(err)
		}
		defer iter.Close()

		count := 0
		for iter.Next() {
			count++
			entry := iter.Entry()
			if !bytes.HasPrefix(entry.Key, []byte("key05")) {
				t.Errorf("Unexpected key: %s", entry.Key)
			}
		}

		if iter.Error() != nil {
			t.Errorf("Iterator error: %v", iter.Error())
		}

		if count != 10 {
			t.Errorf("Expected 10 entries, got %d", count)
		}
	})

	t.Run("PrefixIterator", func(t *testing.T) {
		iter, err := engine.NewPrefixIterator([]byte("key05"))
		if err != nil {
			t.Fatal(err)
		}
		defer iter.Close()

		count := 0
		for iter.Next() {
			count++
			entry := iter.Entry()
			if !bytes.HasPrefix(entry.Key, []byte("key05")) {
				t.Errorf("Unexpected key: %s", entry.Key)
			}
		}

		if count != 10 {
			t.Errorf("Expected 10 entries, got %d", count)
		}
	})
}

func BenchmarkRangeQuery(b *testing.B) {
	dir, err := os.MkdirTemp("", "range_bench")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(dir)

	cfg := DefaultEngineConfig(dir)
	cfg.MemtableSize = 64 * 1024 * 1024 // 64MB
	engine, err := NewEngine(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()

	// Insert test data
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key%05d", i)
		if err := engine.Put([]byte(key), []byte("value12345678901234567890")); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("FullRange", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := engine.Range(nil, nil)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Range1000", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := engine.RangeWithOptions(RangeOptions{
				Start: []byte("key00000"),
				End:   []byte("key01000"),
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("RangeLimit100", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := engine.RangeWithOptions(RangeOptions{
				Limit: 100,
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PrefixScan", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := engine.PrefixWithOptions(PrefixOptions{
				Prefix: []byte("key01"),
				Limit:  100,
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
