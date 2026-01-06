// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// Common errors
var (
	ErrKeyNotFound = errors.New("key not found")
	ErrStoreClosed = errors.New("store is closed")
)

// Default configuration values
const (
	DefaultMemtableSize   = 64 * 1024 * 1024  // 64MB default memtable size
	DefaultBlockCacheSize = 128 * 1024 * 1024 // 128MB default block cache size
	DefaultDirPermissions = 0755              // Directory creation permissions
)

// EngineMetrics tracks engine operation metrics.
type EngineMetrics struct {
	Gets         atomic.Int64
	Puts         atomic.Int64
	Deletes      atomic.Int64
	GetLatencyNs atomic.Int64
	PutLatencyNs atomic.Int64
	Flushes      atomic.Int64
	Compactions  atomic.Int64
	BytesWritten atomic.Int64
	BytesRead    atomic.Int64
}

// Engine is the storage engine with advanced features:
// - Level Manager with multi-level architecture
// - Multiple compaction strategies (Leveled, Size-Tiered, Universal, FIFO)
// - Prefix compression in SSTables
// - WAL fragmentation for large records
type Engine struct {
	dir       string
	memtable  *Memtable
	immutable []*Memtable

	// Core components
	levelManager       *LevelManager
	compactionExecutor *CompactionExecutor
	walManager         *WALManager

	// Configuration
	config           *EngineConfig
	compactionConfig *CompactionConfig

	// State
	timestamp int64
	closed    atomic.Bool

	// Concurrency
	mu        sync.RWMutex
	flushMu   sync.Mutex
	compactMu sync.Mutex

	// Background workers
	flushCh chan *Memtable
	closeCh chan struct{}
	wg      sync.WaitGroup

	// Metrics
	metrics *EngineMetrics
}

// EngineConfig holds configuration for the engine.
type EngineConfig struct {
	Dir                  string
	MemtableSize         int64
	WALSyncMode          WALSyncMode
	BlockCacheSize       int64
	UsePrefixCompression bool
	CompactionStrategy   CompactionStrategyType
}

// DefaultEngineConfig returns default configuration.
func DefaultEngineConfig(dir string) *EngineConfig {
	return &EngineConfig{
		Dir:                  dir,
		MemtableSize:         DefaultMemtableSize,
		WALSyncMode:          WALSyncPeriodic,
		BlockCacheSize:       DefaultBlockCacheSize,
		UsePrefixCompression: true,
		CompactionStrategy:   LeveledCompaction,
	}
}

// NewEngine creates a new storage engine.
func NewEngine(cfg *EngineConfig) (*Engine, error) {
	if cfg == nil {
		return nil, errors.New("config is required")
	}

	if err := os.MkdirAll(cfg.Dir, DefaultDirPermissions); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	// Create compaction config
	compactionConfig := DefaultCompactionConfig()
	compactionConfig.Strategy = cfg.CompactionStrategy

	// Create block cache
	cache := NewBlockCache(cfg.BlockCacheSize)

	// Create SSTable directory
	sstDir := filepath.Join(cfg.Dir, "sst")
	if err := os.MkdirAll(sstDir, DefaultDirPermissions); err != nil {
		return nil, fmt.Errorf("create sst dir: %w", err)
	}

	// Create level manager
	levelManager := NewLevelManager(sstDir, compactionConfig, cache)

	// Load existing SSTables
	if err := loadExistingSSTables(levelManager, sstDir, cache); err != nil {
		return nil, fmt.Errorf("load existing sstables: %w", err)
	}

	engine := &Engine{
		dir:              cfg.Dir,
		memtable:         NewMemtable(0, cfg.MemtableSize),
		immutable:        make([]*Memtable, 0),
		levelManager:     levelManager,
		config:           cfg,
		compactionConfig: compactionConfig,
		flushCh:          make(chan *Memtable, 4),
		closeCh:          make(chan struct{}),
		metrics:          &EngineMetrics{},
	}

	// Create WAL manager
	walDir := filepath.Join(cfg.Dir, "wal")
	walMgr, err := NewWALManager(walDir, cfg.WALSyncMode)
	if err != nil {
		return nil, fmt.Errorf("create wal manager: %w", err)
	}
	engine.walManager = walMgr

	// Recover from WAL
	if err := engine.recover(); err != nil {
		return nil, fmt.Errorf("wal recovery: %w", err)
	}

	// Create and start compaction executor
	strategy := CreateCompactionStrategy(compactionConfig)
	engine.compactionExecutor = NewCompactionExecutor(levelManager, strategy)
	engine.compactionExecutor.Start()

	// Start background workers
	engine.wg.Add(1)
	go engine.flushWorker()

	log.Info("[STORAGE] Engine initialized: dir=%s, memtable_size=%s, compaction=%s",
		cfg.Dir, formatBytes(cfg.MemtableSize), cfg.CompactionStrategy)

	return engine, nil
}

// loadExistingSSTables loads existing SSTable files into the level manager.
func loadExistingSSTables(lm *LevelManager, dir string, cache *BlockCache) error {
	files, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		return err
	}

	var maxFileNum uint64
	for _, file := range files {
		// OpenSSTable handles both new (SST3) and original (SSTB) formats
		reader, err := OpenSSTable(file, cache)
		if err != nil {
			log.Warn("[STORAGE] Failed to open SSTable %s: %v", file, err)
			continue
		}
		lm.AddSSTable(0, reader)

		// Track max file number
		var fileNum uint64
		basename := filepath.Base(file)
		fmt.Sscanf(basename, "%d.sst", &fileNum)
		if fileNum > maxFileNum {
			maxFileNum = fileNum
		}
	}

	lm.SetNextFileNumber(maxFileNum + 1)
	return nil
}

// recover replays WAL entries to rebuild memtable state.
func (e *Engine) recover() error {
	entries, err := e.walManager.Recover()
	if err != nil {
		return err
	}

	for _, entry := range entries {
		switch entry.Type {
		case walEntryPut:
			e.memtable.Put(entry.Key, entry.Value, entry.Timestamp)
		case walEntryDel:
			e.memtable.Delete(entry.Key, entry.Timestamp)
		}

		if entry.Timestamp > e.timestamp {
			e.timestamp = entry.Timestamp
		}
	}

	if len(entries) > 0 {
		log.Info("[STORAGE] Recovered %d entries from WAL", len(entries))
	}

	return nil
}

// Put stores a key-value pair.
func (e *Engine) Put(key, value []byte) error {
	return e.PutWithTimestamp(key, value, e.nextTimestamp())
}

// PutWithTimestamp stores a key-value pair with explicit timestamp.
func (e *Engine) PutWithTimestamp(key, value []byte, timestamp int64) error {
	if e.closed.Load() {
		return ErrStoreClosed
	}

	start := time.Now()
	defer func() {
		e.metrics.Puts.Add(1)
		e.metrics.PutLatencyNs.Add(time.Since(start).Nanoseconds())
		e.metrics.BytesWritten.Add(int64(len(key) + len(value)))
	}()

	e.mu.Lock()
	defer e.mu.Unlock()

	// Write to WAL first (with fragmentation support for large values)
	entry := &WALEntry{
		Type:      walEntryPut,
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
	}
	if err := e.walManager.Append(entry); err != nil {
		return fmt.Errorf("wal append: %w", err)
	}

	// Write to memtable
	if err := e.memtable.Put(key, value, timestamp); err != nil {
		return err
	}

	// Check if memtable should be flushed
	if e.memtable.ShouldFlush() {
		e.triggerFlush()
	}

	return nil
}

// Get retrieves a value by key.
func (e *Engine) Get(key []byte) ([]byte, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	start := time.Now()
	defer func() {
		e.metrics.Gets.Add(1)
		e.metrics.GetLatencyNs.Add(time.Since(start).Nanoseconds())
	}()

	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check active memtable
	if entry, found := e.memtable.Get(key); found {
		if entry.Tombstone || entry.IsExpired() {
			return nil, ErrKeyNotFound
		}
		e.metrics.BytesRead.Add(int64(len(entry.Value)))
		return entry.Value, nil
	}

	// Check immutable memtables (newest first)
	for i := len(e.immutable) - 1; i >= 0; i-- {
		if entry, found := e.immutable[i].Get(key); found {
			if entry.Tombstone || entry.IsExpired() {
				return nil, ErrKeyNotFound
			}
			e.metrics.BytesRead.Add(int64(len(entry.Value)))
			return entry.Value, nil
		}
	}

	// Check SSTables using level manager (with L1+ optimization for leveled compaction)
	entry, level, err := e.levelManager.Get(key)
	if err != nil {
		return nil, err
	}
	if entry != nil {
		if entry.Tombstone || entry.IsExpired() {
			return nil, ErrKeyNotFound
		}
		e.metrics.BytesRead.Add(int64(len(entry.Value)))
		_ = level // Could use for stats
		return entry.Value, nil
	}

	return nil, ErrKeyNotFound
}

// GetEntry returns the full entry for a key, including tombstones.
// This is used by replication and anti-entropy systems that need to see deleted entries.
func (e *Engine) GetEntry(key []byte) (*Entry, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check active memtable - use GetRaw to include tombstones
	if entry, found := e.memtable.GetRaw(key); found {
		return entry, nil
	}

	// Check immutable memtables - use GetRaw to include tombstones
	for i := len(e.immutable) - 1; i >= 0; i-- {
		if entry, found := e.immutable[i].GetRaw(key); found {
			return entry, nil
		}
	}

	// Check SSTables using level manager
	entry, _, err := e.levelManager.Get(key)
	if err != nil {
		return nil, err
	}
	if entry != nil {
		return entry, nil
	}

	return nil, ErrKeyNotFound
}

// Delete marks a key as deleted.
func (e *Engine) Delete(key []byte) error {
	return e.DeleteWithTimestamp(key, e.nextTimestamp())
}

// DeleteWithTimestamp marks a key as deleted with explicit timestamp.
func (e *Engine) DeleteWithTimestamp(key []byte, timestamp int64) error {
	if e.closed.Load() {
		return ErrStoreClosed
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	// Write to WAL
	entry := &WALEntry{
		Type:      walEntryDel,
		Key:       key,
		Timestamp: timestamp,
	}
	if err := e.walManager.Append(entry); err != nil {
		return fmt.Errorf("wal append: %w", err)
	}

	// Write tombstone to memtable
	if err := e.memtable.Delete(key, timestamp); err != nil {
		return err
	}

	e.metrics.Deletes.Add(1)

	if e.memtable.ShouldFlush() {
		e.triggerFlush()
	}

	return nil
}

// triggerFlush freezes current memtable and triggers background flush.
func (e *Engine) triggerFlush() {
	e.memtable.Freeze()
	e.immutable = append(e.immutable, e.memtable)
	e.memtable = NewMemtable(uint64(len(e.immutable)), e.config.MemtableSize)

	// Rotate WAL
	e.walManager.Rotate()

	// Signal flush worker
	select {
	case e.flushCh <- e.immutable[len(e.immutable)-1]:
	default:
	}
}

// flushWorker handles background memtable flushing.
func (e *Engine) flushWorker() {
	defer e.wg.Done()

	for {
		select {
		case mem := <-e.flushCh:
			e.flushMu.Lock()
			if err := e.flushMemtable(mem); err != nil {
				log.Error("[STORAGE] Flush error: %v", err)
			} else {
				// Remove from immutable list
				e.mu.Lock()
				newImmutable := make([]*Memtable, 0, len(e.immutable)-1)
				for _, m := range e.immutable {
					if m.ID() != mem.ID() {
						newImmutable = append(newImmutable, m)
					}
				}
				e.immutable = newImmutable
				e.mu.Unlock()

				e.metrics.Flushes.Add(1)
			}
			e.flushMu.Unlock()

		case <-e.closeCh:
			return
		}
	}
}

// flushMemtable writes a memtable to an SSTable using prefix compression.
func (e *Engine) flushMemtable(mem *Memtable) error {
	entries := mem.Entries()
	if len(entries) == 0 {
		return nil
	}

	fileNum := e.levelManager.GetNextFileNumber()
	filename := filepath.Join(e.levelManager.Dir(), fmt.Sprintf("%016d.sst", fileNum))

	// Use SSTable writer with optional prefix compression
	writer, err := NewSSTableWriterWithCompression(filename, ssTableBlockSize, uint64(len(entries)), e.config.UsePrefixCompression)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		if err := writer.Add(entry); err != nil {
			return err
		}
	}

	if err := writer.Close(); err != nil {
		return err
	}

	reader, err := OpenSSTable(filename, e.levelManager.BlockCache())
	if err != nil {
		return err
	}

	e.levelManager.AddSSTable(0, reader)

	log.Debug("[STORAGE] Flushed memtable to %s (L0, %d entries)", filename, len(entries))
	return nil
}

// Range returns all entries in the given key range [start, end).
func (e *Engine) Range(start, end []byte) ([]*Entry, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	// Collect iterators from all sources
	var iters []Iterator

	// Active memtable
	iters = append(iters, newSkipListRangeIterator(e.memtable.skipList, start))

	// Immutable memtables
	for i := len(e.immutable) - 1; i >= 0; i-- {
		iters = append(iters, newSkipListRangeIterator(e.immutable[i].skipList, start))
	}

	// SSTables from level manager
	for level := 0; level < e.levelManager.MaxLevels(); level++ {
		for _, sst := range e.levelManager.GetLevel(level) {
			if start != nil && sst.LastKey() != nil && bytes.Compare(sst.LastKey(), start) < 0 {
				continue
			}
			if end != nil && sst.FirstKey() != nil && bytes.Compare(sst.FirstKey(), end) >= 0 {
				continue
			}
			// Try to use SSTableReader-specific range iterator if available
			if sstReader, ok := sst.(*SSTableReader); ok {
				iters = append(iters, newSSTableRangeIterator(sstReader, start))
			} else {
				// For other SSTable types, use regular iterator
				// TODO: Implement range filtering wrapper if needed
				iters = append(iters, sst.Iterator())
			}
		}
	}

	// Create merge iterator
	mergeIter := newMergeIterator(iters)
	defer mergeIter.Close()

	// Wrap with range bounds
	rangeIter := newRangeIterator(mergeIter, start, end)

	var entries []*Entry
	for rangeIter.Next() {
		entry := rangeIter.Entry()
		entryCopy := &Entry{
			Key:       append([]byte{}, entry.Key...),
			Value:     append([]byte{}, entry.Value...),
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			TTL:       entry.TTL,
		}
		entries = append(entries, entryCopy)
	}

	return entries, rangeIter.Error()
}

// RangeWithOptions performs a range query with options.
func (e *Engine) RangeWithOptions(opts RangeOptions) ([]*Entry, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	iter, err := e.NewRangeIterator(opts.Start, opts.End)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var entries []*Entry
	count := 0

	for iter.Next() {
		if opts.Limit > 0 && count >= opts.Limit {
			break
		}
		entry := iter.Entry()
		entryCopy := &Entry{
			Key:       append([]byte{}, entry.Key...),
			Value:     append([]byte{}, entry.Value...),
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			TTL:       entry.TTL,
		}
		entries = append(entries, entryCopy)
		count++
	}

	if err := iter.Error(); err != nil {
		return nil, err
	}

	return entries, nil
}

// Scan performs a range scan and returns a ScanResult with pagination support.
func (e *Engine) Scan(opts RangeOptions) (*ScanResult, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	iter, err := e.NewRangeIterator(opts.Start, opts.End)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	result := &ScanResult{
		Entries: make([]*Entry, 0),
	}

	for iter.Next() {
		if opts.Limit > 0 && result.Count >= opts.Limit {
			if iter.Next() {
				result.HasMore = true
				result.NextCursor = append([]byte{}, iter.Entry().Key...)
			}
			break
		}

		entry := iter.Entry()
		entryCopy := &Entry{
			Key:       append([]byte{}, entry.Key...),
			Value:     append([]byte{}, entry.Value...),
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			TTL:       entry.TTL,
		}
		result.Entries = append(result.Entries, entryCopy)
		result.Count++
	}

	if err := iter.Error(); err != nil {
		return nil, err
	}

	return result, nil
}

// prefixEnd returns the end key for a prefix scan.
// It increments the last byte to get the first key after the prefix.
func prefixEnd(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xFF {
			end[i]++
			return end[:i+1]
		}
	}
	return nil // prefix is all 0xFF bytes
}

// Prefix returns all entries with the given prefix.
func (e *Engine) Prefix(prefix []byte) ([]*Entry, error) {
	end := prefixEnd(prefix)
	return e.Range(prefix, end)
}

// PrefixWithOptions performs a prefix query with options.
func (e *Engine) PrefixWithOptions(opts PrefixOptions) ([]*Entry, error) {
	end := prefixEnd(opts.Prefix)
	return e.RangeWithOptions(RangeOptions{
		Start: opts.Prefix,
		End:   end,
		Limit: opts.Limit,
	})
}

// PrefixScan performs a prefix scan with pagination support.
func (e *Engine) PrefixScan(opts PrefixOptions) (*ScanResult, error) {
	end := prefixEnd(opts.Prefix)
	return e.Scan(RangeOptions{
		Start: opts.Prefix,
		End:   end,
		Limit: opts.Limit,
	})
}

// NewRangeIterator creates a new iterator for the given range.
func (e *Engine) NewRangeIterator(start, end []byte) (Iterator, error) {
	if e.closed.Load() {
		return nil, ErrStoreClosed
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	var iters []Iterator

	// Active memtable
	iters = append(iters, newSkipListRangeIterator(e.memtable.skipList, start))

	// Immutable memtables
	for i := len(e.immutable) - 1; i >= 0; i-- {
		iters = append(iters, newSkipListRangeIterator(e.immutable[i].skipList, start))
	}

	// SSTables
	for level := 0; level < e.levelManager.MaxLevels(); level++ {
		for _, sst := range e.levelManager.GetLevel(level) {
			if start != nil && sst.LastKey() != nil && bytes.Compare(sst.LastKey(), start) < 0 {
				continue
			}
			if end != nil && sst.FirstKey() != nil && bytes.Compare(sst.FirstKey(), end) >= 0 {
				continue
			}
			if sstReader, ok := sst.(*SSTableReader); ok {
				iters = append(iters, newSSTableRangeIterator(sstReader, start))
			} else {
				iters = append(iters, sst.Iterator())
			}
		}
	}

	mergeIter := newMergeIterator(iters)
	return newRangeIterator(mergeIter, start, end), nil
}

// NewPrefixIterator creates a new iterator for the given prefix.
func (e *Engine) NewPrefixIterator(prefix []byte) (Iterator, error) {
	end := prefixEnd(prefix)
	return e.NewRangeIterator(prefix, end)
}

// AllEntriesIterator returns an iterator over all entries in the engine.
func (e *Engine) AllEntriesIterator() (Iterator, error) {
	return e.NewRangeIterator(nil, nil)
}

// AllEntries returns all entries in the engine.
// WARNING: This can use a lot of memory for large databases.
func (e *Engine) AllEntries() ([]*Entry, error) {
	return e.Range(nil, nil)
}

// StreamAllEntries iterates over all entries and calls the provided callback for each.
// This is more memory-efficient than AllEntries() for large datasets.
func (e *Engine) StreamAllEntries(callback func(*Entry) error) error {
	iter, err := e.AllEntriesIterator()
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.Next() {
		entry := iter.Entry()
		entryCopy := &Entry{
			Key:       append([]byte{}, entry.Key...),
			Value:     append([]byte{}, entry.Value...),
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			TTL:       entry.TTL,
		}
		if err := callback(entryCopy); err != nil {
			return err
		}
	}

	return iter.Error()
}

// StreamAllEntriesBatched iterates over all entries in batches.
func (e *Engine) StreamAllEntriesBatched(batchSize int, callback func([]*Entry) error) error {
	if batchSize <= 0 {
		batchSize = 1000
	}

	iter, err := e.AllEntriesIterator()
	if err != nil {
		return err
	}
	defer iter.Close()

	batch := make([]*Entry, 0, batchSize)

	for iter.Next() {
		entry := iter.Entry()
		entryCopy := &Entry{
			Key:       append([]byte{}, entry.Key...),
			Value:     append([]byte{}, entry.Value...),
			Timestamp: entry.Timestamp,
			Tombstone: entry.Tombstone,
			TTL:       entry.TTL,
		}
		batch = append(batch, entryCopy)

		if len(batch) >= batchSize {
			if err := callback(batch); err != nil {
				return err
			}
			batch = make([]*Entry, 0, batchSize)
		}
	}

	// Send remaining entries
	if len(batch) > 0 {
		if err := callback(batch); err != nil {
			return err
		}
	}

	return iter.Error()
}

// ForceFlush forces a flush of the current memtable.
func (e *Engine) ForceFlush() error {
	e.mu.Lock()
	if e.memtable.Count() > 0 {
		e.triggerFlush()
	}
	e.mu.Unlock()

	// Wait for flush to complete
	e.flushMu.Lock()
	e.flushMu.Unlock()

	return nil
}

// ForceCompact forces compaction.
func (e *Engine) ForceCompact() error {
	return e.compactionExecutor.TriggerCompaction()
}

// nextTimestamp returns the next logical timestamp.
func (e *Engine) nextTimestamp() int64 {
	return atomic.AddInt64(&e.timestamp, 1)
}

// Stats returns engine statistics.
func (e *Engine) Stats() EngineStats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	levelInfos := e.levelManager.GetLevelInfo()
	compactionStats := e.levelManager.Stats()

	// Calculate total SSTable count across all levels
	var sstableCount int64
	for _, level := range levelInfos {
		sstableCount += int64(level.FileCount)
	}

	// Calculate average latencies in microseconds
	gets := e.metrics.Gets.Load()
	puts := e.metrics.Puts.Load()

	var avgGetLatencyUs, avgPutLatencyUs float64
	if gets > 0 {
		avgGetLatencyUs = float64(e.metrics.GetLatencyNs.Load()) / float64(gets) / 1000.0
	}
	if puts > 0 {
		avgPutLatencyUs = float64(e.metrics.PutLatencyNs.Load()) / float64(puts) / 1000.0
	}

	// Get total compactions from compaction stats
	var compactions int64
	if compactionStats != nil {
		compactions = int64(compactionStats.CompactionsRun)
	}

	return EngineStats{
		MemtableSize:       e.memtable.Size(),
		MemtableCount:      e.memtable.Count(),
		ImmutableCount:     len(e.immutable),
		LevelInfo:          levelInfos,
		CompactionStats:    compactionStats,
		Gets:               gets,
		Puts:               puts,
		Deletes:            e.metrics.Deletes.Load(),
		Flushes:            e.metrics.Flushes.Load(),
		BytesWritten:       e.metrics.BytesWritten.Load(),
		BytesRead:          e.metrics.BytesRead.Load(),
		CompactionStrategy: e.compactionConfig.Strategy.String(),
		SSTableCount:       sstableCount,
		Compactions:        compactions,
		AvgGetLatencyUs:    avgGetLatencyUs,
		AvgPutLatencyUs:    avgPutLatencyUs,
	}
}

// EngineStats holds engine statistics.
type EngineStats struct {
	MemtableSize       int64
	MemtableCount      int64
	ImmutableCount     int
	LevelInfo          []LevelInfo
	CompactionStats    *CompactionStats
	Gets               int64
	Puts               int64
	Deletes            int64
	Flushes            int64
	BytesWritten       int64
	BytesRead          int64
	CompactionStrategy string
	SSTableCount       int64   // Total number of SSTables across all levels
	Compactions        int64   // Total compactions performed
	AvgGetLatencyUs    float64 // Average get latency in microseconds
	AvgPutLatencyUs    float64 // Average put latency in microseconds
}

// PrintStats prints engine statistics.
func (e *Engine) PrintStats() {
	stats := e.Stats()
	fmt.Println("Engine Statistics:")
	fmt.Println("===========================")
	fmt.Printf("Memtable: %s (%d entries)\n", formatBytes(stats.MemtableSize), stats.MemtableCount)
	fmt.Printf("Immutable memtables: %d\n", stats.ImmutableCount)
	fmt.Printf("Compaction strategy: %s\n", stats.CompactionStrategy)
	fmt.Println("\nLevel Information:")
	for _, info := range stats.LevelInfo {
		if info.FileCount > 0 {
			fmt.Printf("  L%d: %d files, %s, score=%.2f\n",
				info.Level, info.FileCount, formatBytes(info.TotalSize), info.Score)
		}
	}
	fmt.Println("\nOperations:")
	fmt.Printf("  Gets: %d, Puts: %d, Deletes: %d, Flushes: %d\n",
		stats.Gets, stats.Puts, stats.Deletes, stats.Flushes)
	fmt.Printf("  Bytes written: %s, Bytes read: %s\n",
		formatBytes(stats.BytesWritten), formatBytes(stats.BytesRead))
	if stats.CompactionStats != nil {
		fmt.Println("\nCompaction Stats:")
		fmt.Printf("  Compactions run: %d (L0: %d, LN: %d)\n",
			stats.CompactionStats.CompactionsRun,
			stats.CompactionStats.Level0Compactions,
			stats.CompactionStats.LevelNCompactions)
	}
}

// Close closes the storage engine.
func (e *Engine) Close() error {
	if e.closed.Swap(true) {
		return nil // Already closed
	}

	log.Info("[STORAGE] Shutting down storage engine")

	// Stop compaction
	if e.compactionExecutor != nil {
		e.compactionExecutor.Stop()
	}

	// Signal workers to stop
	close(e.closeCh)
	e.wg.Wait()

	// Flush remaining data
	e.mu.Lock()
	if e.memtable.Count() > 0 {
		e.flushMemtable(e.memtable)
	}
	for _, mem := range e.immutable {
		e.flushMemtable(mem)
	}
	e.mu.Unlock()

	// Close components
	if e.walManager != nil {
		e.walManager.Close()
	}
	e.levelManager.Close()

	return nil
}
