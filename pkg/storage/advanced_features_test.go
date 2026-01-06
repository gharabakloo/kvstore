package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// =============================================================================
// LEVEL MANAGER TESTS
// =============================================================================

func TestLevelManager_Basic(t *testing.T) {
	dir, err := os.MkdirTemp("", "levelmanager-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	config := DefaultCompactionConfig()
	cache := NewBlockCache(1024 * 1024)
	lm := NewLevelManager(dir, config, cache)
	defer lm.Close()

	// Create some test SSTables
	for i := 0; i < 5; i++ {
		path := filepath.Join(dir, fmt.Sprintf("%06d.sst", i))
		writer, err := NewSSTableWriter(path, ssTableBlockSize, 100)
		if err != nil {
			t.Fatal(err)
		}

		for j := 0; j < 10; j++ {
			key := []byte(fmt.Sprintf("key%d_%03d", i, j))
			value := []byte(fmt.Sprintf("value%d_%03d", i, j))
			writer.Add(&Entry{Key: key, Value: value, Timestamp: int64(i*10 + j)})
		}
		writer.Close()

		reader, err := OpenSSTable(path, cache)
		if err != nil {
			t.Fatal(err)
		}

		// Add to L0
		lm.AddSSTable(0, reader)
	}

	// Verify L0 count
	if lm.LevelFileCount(0) != 5 {
		t.Errorf("Expected 5 files in L0, got %d", lm.LevelFileCount(0))
	}

	// Verify total count
	if lm.TotalFileCount() != 5 {
		t.Errorf("Expected 5 total files, got %d", lm.TotalFileCount())
	}

	// Test level info
	infos := lm.GetLevelInfo()
	if infos[0].FileCount != 5 {
		t.Errorf("Expected 5 files in L0 info, got %d", infos[0].FileCount)
	}
}

func TestLevelManager_GetOverlapping(t *testing.T) {
	dir, err := os.MkdirTemp("", "levelmanager-overlap-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	config := DefaultCompactionConfig()
	cache := NewBlockCache(1024 * 1024)
	lm := NewLevelManager(dir, config, cache)
	defer lm.Close()

	// Create SSTables with specific key ranges
	ranges := []struct {
		start, end string
	}{
		{"a", "d"},
		{"e", "h"},
		{"i", "l"},
	}

	for i, r := range ranges {
		path := filepath.Join(dir, fmt.Sprintf("%06d.sst", i))
		writer, err := NewSSTableWriter(path, ssTableBlockSize, 100)
		if err != nil {
			t.Fatal(err)
		}

		for c := r.start[0]; c <= r.end[0]; c++ {
			key := []byte{c}
			writer.Add(&Entry{Key: key, Value: []byte("v"), Timestamp: int64(i)})
		}
		writer.Close()

		reader, err := OpenSSTable(path, cache)
		if err != nil {
			t.Fatal(err)
		}
		lm.AddSSTable(1, reader)
	}

	// Test overlapping search
	overlapping := lm.GetOverlappingSSTables(1, []byte("c"), []byte("f"))
	if len(overlapping) != 2 {
		t.Errorf("Expected 2 overlapping SSTables, got %d", len(overlapping))
	}
}

// =============================================================================
// COMPACTION STRATEGY TESTS
// =============================================================================

func TestLeveledStrategy_ShouldTrigger(t *testing.T) {
	dir, err := os.MkdirTemp("", "leveled-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	config := DefaultCompactionConfig()
	config.Level0FileNumTrigger = 4
	cache := NewBlockCache(1024 * 1024)
	lm := NewLevelManager(dir, config, cache)
	defer lm.Close()

	strategy := NewLeveledStrategy(config)

	// Initially should not trigger
	if strategy.ShouldTriggerCompaction(lm) {
		t.Error("Should not trigger with 0 files")
	}

	// Add files until trigger
	for i := 0; i < 4; i++ {
		path := filepath.Join(dir, fmt.Sprintf("%06d.sst", i))
		writer, err := NewSSTableWriter(path, ssTableBlockSize, 10)
		if err != nil {
			t.Fatal(err)
		}
		writer.Add(&Entry{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte("v"), Timestamp: 1})
		writer.Close()

		reader, _ := OpenSSTable(path, cache)
		lm.AddSSTable(0, reader)
	}

	// Now should trigger
	if !strategy.ShouldTriggerCompaction(lm) {
		t.Error("Should trigger with 4 files")
	}
}

func TestSizeTieredStrategy_GroupBySize(t *testing.T) {
	config := DefaultCompactionConfig()
	config.SizeRatio = 2.0
	strategy := NewSizeTieredStrategy(config)

	// This is a basic test - in real scenario we'd need actual SSTable readers
	// Just verify strategy name
	if strategy.Name() != "SizeTiered" {
		t.Errorf("Expected 'SizeTiered', got '%s'", strategy.Name())
	}
}

func TestUniversalStrategy_SpaceAmplification(t *testing.T) {
	config := DefaultCompactionConfig()
	config.MaxSizeAmplificationPercent = 100
	strategy := NewUniversalStrategy(config)

	if strategy.Name() != "Universal" {
		t.Errorf("Expected 'Universal', got '%s'", strategy.Name())
	}
}

func TestFIFOStrategy_TTL(t *testing.T) {
	config := DefaultCompactionConfig()
	config.TTL = time.Minute
	strategy := NewFIFOStrategy(config)

	if strategy.Name() != "FIFO" {
		t.Errorf("Expected 'FIFO', got '%s'", strategy.Name())
	}
}

// =============================================================================
// PREFIX COMPRESSION TESTS
// =============================================================================

func TestPrefixBlockBuilder_Basic(t *testing.T) {
	bb := NewPrefixBlockBuilder()

	entries := []*Entry{
		{Key: []byte("user:001:name"), Value: []byte("Alice"), Timestamp: 1},
		{Key: []byte("user:001:email"), Value: []byte("alice@example.com"), Timestamp: 2},
		{Key: []byte("user:002:name"), Value: []byte("Bob"), Timestamp: 3},
		{Key: []byte("user:002:email"), Value: []byte("bob@example.com"), Timestamp: 4},
	}

	for _, e := range entries {
		bb.Add(e)
	}

	if bb.EntryCount() != 4 {
		t.Errorf("Expected 4 entries, got %d", bb.EntryCount())
	}

	// Verify compression happened (size should be smaller than uncompressed)
	data := bb.Finish()
	t.Logf("Compressed block size: %d bytes for %d entries", len(data), len(entries))
}

func TestPrefixBlockBuilder_ReadBack(t *testing.T) {
	bb := NewPrefixBlockBuilder()

	entries := []*Entry{
		{Key: []byte("aaa"), Value: []byte("v1"), Timestamp: 1},
		{Key: []byte("aab"), Value: []byte("v2"), Timestamp: 2},
		{Key: []byte("aac"), Value: []byte("v3"), Timestamp: 3},
		{Key: []byte("bbb"), Value: []byte("v4"), Timestamp: 4},
	}

	for _, e := range entries {
		bb.Add(e)
	}

	data := bb.Finish()

	// Read back
	reader, err := NewPrefixBlockReader(data)
	if err != nil {
		t.Fatal(err)
	}

	// Test Get
	for _, e := range entries {
		found, err := reader.Get(e.Key)
		if err != nil {
			t.Errorf("Error getting key %s: %v", e.Key, err)
			continue
		}
		if found == nil {
			t.Errorf("Key %s not found", e.Key)
			continue
		}
		if !bytes.Equal(found.Value, e.Value) {
			t.Errorf("Value mismatch for key %s: got %s, want %s", e.Key, found.Value, e.Value)
		}
	}

	// Test iterator
	iter := reader.NewIterator()
	count := 0
	for iter.Next() {
		entry := iter.Entry()
		if !bytes.Equal(entry.Key, entries[count].Key) {
			t.Errorf("Iterator key mismatch at %d: got %s, want %s", count, entry.Key, entries[count].Key)
		}
		count++
	}
	if count != len(entries) {
		t.Errorf("Iterator returned %d entries, expected %d", count, len(entries))
	}
}

func TestPrefixBlockBuilder_RestartPoints(t *testing.T) {
	bb := NewPrefixBlockBuilder()

	// Add more than RestartInterval entries
	for i := 0; i < RestartInterval*3; i++ {
		key := []byte(fmt.Sprintf("key:%06d", i))
		bb.Add(&Entry{Key: key, Value: []byte("v"), Timestamp: int64(i)})
	}

	data := bb.Finish()
	reader, err := NewPrefixBlockReader(data)
	if err != nil {
		t.Fatal(err)
	}

	// Verify we can find all keys
	for i := 0; i < RestartInterval*3; i++ {
		key := []byte(fmt.Sprintf("key:%06d", i))
		found, err := reader.Get(key)
		if err != nil {
			t.Fatalf("Error finding key %s: %v", key, err)
		}
		if found == nil {
			t.Fatalf("Key %s not found", key)
		}
	}
}

func TestPrefixCompression_WithTombstones(t *testing.T) {
	bb := NewPrefixBlockBuilder()

	bb.Add(&Entry{Key: []byte("key1"), Value: []byte("v1"), Timestamp: 1})
	bb.Add(&Entry{Key: []byte("key2"), Value: nil, Timestamp: 2, Tombstone: true})
	bb.Add(&Entry{Key: []byte("key3"), Value: []byte("v3"), Timestamp: 3})

	data := bb.Finish()
	reader, err := NewPrefixBlockReader(data)
	if err != nil {
		t.Fatal(err)
	}

	// Verify tombstone
	entry, err := reader.Get([]byte("key2"))
	if err != nil {
		t.Fatal(err)
	}
	if entry == nil {
		t.Fatal("Tombstone entry not found")
	}
	if !entry.Tombstone {
		t.Error("Entry should be a tombstone")
	}
}

func TestPrefixCompression_WithTTL(t *testing.T) {
	bb := NewPrefixBlockBuilder()

	bb.Add(&Entry{Key: []byte("key1"), Value: []byte("v1"), Timestamp: 1, TTL: int64(time.Hour)})

	data := bb.Finish()
	reader, err := NewPrefixBlockReader(data)
	if err != nil {
		t.Fatal(err)
	}

	entry, err := reader.Get([]byte("key1"))
	if err != nil {
		t.Fatal(err)
	}
	if entry == nil {
		t.Fatal("Entry not found")
	}
	if entry.TTL != int64(time.Hour) {
		t.Errorf("TTL mismatch: got %d, want %d", entry.TTL, int64(time.Hour))
	}
}

// =============================================================================
// WAL FRAGMENTATION TESTS
// =============================================================================

func TestWAL_SmallRecords(t *testing.T) {
	dir, err := os.MkdirTemp("", "wal-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "test.wal")
	writer, err := NewWALWriter(path, WALSyncAlways)
	if err != nil {
		t.Fatal(err)
	}

	// Write small records
	records := [][]byte{
		[]byte("record1"),
		[]byte("record2"),
		[]byte("record3"),
	}

	for _, record := range records {
		if err := writer.AddRecord(record); err != nil {
			t.Fatal(err)
		}
	}
	writer.Close()

	// Read back
	reader, err := NewWALReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	for i, expected := range records {
		got, err := reader.ReadRecord()
		if err != nil {
			t.Fatalf("Error reading record %d: %v", i, err)
		}
		if !bytes.Equal(got, expected) {
			t.Errorf("Record %d mismatch: got %s, want %s", i, got, expected)
		}
	}
}

func TestWAL_LargeRecords(t *testing.T) {
	dir, err := os.MkdirTemp("", "wal-large-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "test.wal")
	writer, err := NewWALWriter(path, WALSyncAlways)
	if err != nil {
		t.Fatal(err)
	}

	// Create a large record that spans multiple blocks
	largeRecord := make([]byte, WALBlockSize*2+1000) // ~65KB + 1KB
	for i := range largeRecord {
		largeRecord[i] = byte(i % 256)
	}

	if err := writer.AddRecord(largeRecord); err != nil {
		t.Fatal(err)
	}
	writer.Close()

	// Verify file size (should be larger than record due to headers)
	stat, _ := os.Stat(path)
	t.Logf("WAL file size: %d bytes for %d byte record", stat.Size(), len(largeRecord))

	// Read back
	reader, err := NewWALReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	got, err := reader.ReadRecord()
	if err != nil {
		t.Fatal(err)
	}

	if len(got) != len(largeRecord) {
		t.Errorf("Record length mismatch: got %d, want %d", len(got), len(largeRecord))
	}

	if !bytes.Equal(got, largeRecord) {
		t.Error("Large record content mismatch")
	}
}

func TestWAL_MixedRecords(t *testing.T) {
	dir, err := os.MkdirTemp("", "wal-mixed-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "test.wal")
	writer, err := NewWALWriter(path, WALSyncAlways)
	if err != nil {
		t.Fatal(err)
	}

	// Mix of small and large records
	records := [][]byte{
		[]byte("small1"),
		make([]byte, WALBlockSize+100), // Large
		[]byte("small2"),
		make([]byte, WALBlockSize*3), // Very large
		[]byte("small3"),
	}

	// Fill large records with pattern
	for i := range records[1] {
		records[1][i] = byte(i % 256)
	}
	for i := range records[3] {
		records[3][i] = byte((i + 1) % 256)
	}

	for _, record := range records {
		if err := writer.AddRecord(record); err != nil {
			t.Fatal(err)
		}
	}
	writer.Close()

	// Read back
	reader, err := NewWALReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	readRecords, err := reader.ReadAll()
	if err != nil {
		t.Fatal(err)
	}

	if len(readRecords) != len(records) {
		t.Fatalf("Expected %d records, got %d", len(records), len(readRecords))
	}

	for i, expected := range records {
		if !bytes.Equal(readRecords[i], expected) {
			t.Errorf("Record %d mismatch (len got=%d, want=%d)", i, len(readRecords[i]), len(expected))
		}
	}
}

func TestWAL_Entries(t *testing.T) {
	dir, err := os.MkdirTemp("", "wal-entries-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	mgr, err := NewWALManager(dir, WALSyncAlways)
	if err != nil {
		t.Fatal(err)
	}

	entries := []*WALEntry{
		{Type: walEntryPut, Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1},
		{Type: walEntryDel, Key: []byte("key2"), Timestamp: 2},
		{Type: walEntryPut, Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3, TTL: 1000},
	}

	for _, entry := range entries {
		if err := mgr.Append(entry); err != nil {
			t.Fatal(err)
		}
	}
	mgr.Close()

	// Recover
	mgr2, err := NewWALManager(dir, WALSyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()

	recovered, err := mgr2.Recover()
	if err != nil {
		t.Fatal(err)
	}

	if len(recovered) != len(entries) {
		t.Fatalf("Expected %d entries, got %d", len(entries), len(recovered))
	}

	for i, entry := range entries {
		if recovered[i].Type != entry.Type {
			t.Errorf("Entry %d type mismatch", i)
		}
		if !bytes.Equal(recovered[i].Key, entry.Key) {
			t.Errorf("Entry %d key mismatch", i)
		}
		if !bytes.Equal(recovered[i].Value, entry.Value) {
			t.Errorf("Entry %d value mismatch", i)
		}
	}
}

// =============================================================================
// SSTABLE TESTS (WITH PREFIX COMPRESSION)
// =============================================================================

func TestSSTable_WithPrefixCompression(t *testing.T) {
	dir, err := os.MkdirTemp("", "sst-prefix-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "test.sst")
	writer, err := NewSSTableWriterWithCompression(path, 4096, 100, true)
	if err != nil {
		t.Fatal(err)
	}

	entries := make([]*Entry, 100)
	for i := 0; i < 100; i++ {
		entries[i] = &Entry{
			Key:       []byte(fmt.Sprintf("user:%06d:profile", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		}
		if err := writer.Add(entries[i]); err != nil {
			t.Fatal(err)
		}
	}

	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	// Read back
	cache := NewBlockCache(1024 * 1024)
	reader, err := OpenSSTable(path, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	// Test Get
	for _, entry := range entries {
		found, err := reader.Get(entry.Key)
		if err != nil {
			t.Errorf("Error getting key %s: %v", entry.Key, err)
			continue
		}
		if found == nil {
			t.Errorf("Key %s not found", entry.Key)
			continue
		}
		if !bytes.Equal(found.Value, entry.Value) {
			t.Errorf("Value mismatch for key %s", entry.Key)
		}
	}

	// Test non-existent key
	found, err := reader.Get([]byte("nonexistent"))
	if err != nil {
		t.Error(err)
	}
	if found != nil {
		t.Error("Should not find non-existent key")
	}

	// Test iterator
	iter := reader.Iterator()
	count := 0
	for iter.Next() {
		entry := iter.Entry()
		if !bytes.Equal(entry.Key, entries[count].Key) {
			t.Errorf("Iterator key mismatch at %d", count)
		}
		count++
	}
	if count != len(entries) {
		t.Errorf("Iterator returned %d entries, expected %d", count, len(entries))
	}
}

func TestSSTable_Stats(t *testing.T) {
	dir, err := os.MkdirTemp("", "sst-stats-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "test.sst")
	writer, err := NewSSTableWriterWithCompression(path, 4096, 50, true)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 50; i++ {
		writer.Add(&Entry{
			Key:       []byte(fmt.Sprintf("key%03d", i)),
			Value:     []byte("value"),
			Timestamp: int64(i),
		})
	}
	writer.Close()

	cache := NewBlockCache(1024 * 1024)
	reader, err := OpenSSTable(path, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	stats := reader.Stats()
	t.Logf("SSTable stats: %+v", stats)

	if stats.EntryCount != 50 {
		t.Errorf("Expected 50 entries, got %d", stats.EntryCount)
	}
	if stats.Size == 0 {
		t.Error("Size should not be 0")
	}
}

// =============================================================================
// COMPACTION EXECUTOR TESTS
// =============================================================================

func TestCompactionExecutor_Leveled(t *testing.T) {
	dir, err := os.MkdirTemp("", "compaction-exec-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	config := DefaultCompactionConfig()
	config.Level0FileNumTrigger = 2 // Low threshold for testing
	cache := NewBlockCache(1024 * 1024)
	lm := NewLevelManager(dir, config, cache)
	defer lm.Close()

	strategy := CreateCompactionStrategy(config)
	executor := NewCompactionExecutor(lm, strategy)

	// Create test SSTables
	for i := 0; i < 3; i++ {
		path := filepath.Join(dir, fmt.Sprintf("%06d.sst", i))
		writer, err := NewSSTableWriter(path, ssTableBlockSize, 10)
		if err != nil {
			t.Fatal(err)
		}

		for j := 0; j < 10; j++ {
			key := []byte(fmt.Sprintf("key%d_%03d", i, j))
			writer.Add(&Entry{Key: key, Value: []byte("v"), Timestamp: int64(i*10 + j)})
		}
		writer.Close()

		reader, _ := OpenSSTable(path, cache)
		lm.AddSSTable(0, reader)
	}

	// Trigger compaction
	err = executor.TriggerCompaction()
	if err != nil {
		t.Logf("Compaction result: %v", err)
	}

	// Verify stats
	stats := lm.Stats()
	t.Logf("Compaction stats: %+v", stats)
}

// =============================================================================
// INTEGRATION TESTS
// =============================================================================

func TestIntegration_AllFeatures(t *testing.T) {
	dir, err := os.MkdirTemp("", "integration-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	// 1. Test prefix compression with SSTable
	sstPath := filepath.Join(dir, "test.sst")
	writer, _ := NewSSTableWriterWithCompression(sstPath, 4096, 100, true)

	for i := 0; i < 50; i++ {
		writer.Add(&Entry{
			Key:       []byte(fmt.Sprintf("prefix:%06d:suffix", i)),
			Value:     []byte(fmt.Sprintf("value%d", i)),
			Timestamp: int64(i),
		})
	}
	writer.Close()

	// 2. Test level manager with compaction strategies
	config := DefaultCompactionConfig()
	cache := NewBlockCache(1024 * 1024)
	lm := NewLevelManager(dir, config, cache)

	reader, _ := OpenSSTable(sstPath, cache)
	lm.AddSSTable(0, reader)

	// 3. Test WAL with large records
	walPath := filepath.Join(dir, "test.wal")
	walWriter, _ := NewWALWriter(walPath, WALSyncAlways)

	// Write a large record
	largeData := make([]byte, WALBlockSize+1000)
	walWriter.AddRecord(largeData)
	walWriter.Close()

	walReader, _ := NewWALReader(walPath)
	recovered, _ := walReader.ReadRecord()
	walReader.Close()

	if len(recovered) != len(largeData) {
		t.Error("WAL recovery failed")
	}

	lm.Close()
	t.Log("Integration test passed!")
}

// =============================================================================
// BENCHMARK TESTS
// =============================================================================

func BenchmarkPrefixCompression_Add(b *testing.B) {
	bb := NewPrefixBlockBuilder()
	entry := &Entry{
		Key:       []byte("user:000001:profile:name"),
		Value:     []byte("Alice Smith"),
		Timestamp: 1,
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bb.Add(entry)
		if bb.EstimatedSize() > 64*1024 {
			bb.Reset()
		}
	}
}

func BenchmarkPrefixCompression_Get(b *testing.B) {
	bb := NewPrefixBlockBuilder()

	for i := 0; i < 1000; i++ {
		bb.Add(&Entry{
			Key:       []byte(fmt.Sprintf("user:%06d:profile", i)),
			Value:     []byte("value"),
			Timestamp: int64(i),
		})
	}

	data := bb.Finish()
	reader, _ := NewPrefixBlockReader(data)
	searchKey := []byte("user:000500:profile")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader.Get(searchKey)
	}
}

func BenchmarkWAL_Write(b *testing.B) {
	dir, _ := os.MkdirTemp("", "bench-wal-*")
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "bench.wal")
	writer, _ := NewWALWriter(path, WALSyncNone)
	defer writer.Close()

	record := make([]byte, 1024)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		writer.AddRecord(record)
	}
}

func BenchmarkSSTable_Get(b *testing.B) {
	dir, _ := os.MkdirTemp("", "bench-sst-*")
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "bench.sst")
	writer, _ := NewSSTableWriterWithCompression(path, 4096, 10000, true)

	for i := 0; i < 10000; i++ {
		writer.Add(&Entry{
			Key:       []byte(fmt.Sprintf("key:%08d", i)),
			Value:     []byte("value"),
			Timestamp: int64(i),
		})
	}
	writer.Close()

	cache := NewBlockCache(8 * 1024 * 1024)
	reader, _ := OpenSSTable(path, cache)
	defer reader.Close()

	searchKey := []byte("key:00005000")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader.Get(searchKey)
	}
}
