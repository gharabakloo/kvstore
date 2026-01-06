// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

// =============================================================================
// COMPACTION CONFIGURATION
// =============================================================================

// CompactionStrategyType represents compaction strategy types.
type CompactionStrategyType int

const (
	LeveledCompaction CompactionStrategyType = iota
	SizeTieredCompaction
	UniversalCompaction
	FIFOCompaction
)

func (c CompactionStrategyType) String() string {
	switch c {
	case LeveledCompaction:
		return "Leveled"
	case SizeTieredCompaction:
		return "SizeTiered"
	case UniversalCompaction:
		return "Universal"
	case FIFOCompaction:
		return "FIFO"
	default:
		return "Unknown"
	}
}

// CompactionConfig holds compaction-related configuration.
type CompactionConfig struct {
	Strategy CompactionStrategyType

	// General settings
	MaxLevels int

	// Leveled compaction settings
	Level0FileNumTrigger       int     // L0 files to trigger compaction
	Level0SlowdownTrigger      int     // L0 files to slow down writes
	Level0StopTrigger          int     // L0 files to stop writes
	MaxBytesForLevelBase       int64   // L1 max size
	MaxBytesForLevelMultiplier float64 // Each level is this much larger
	TargetFileSizeBase         int64   // Target SSTable size
	TargetFileSizeMultiplier   float64 // File size multiplier per level
	MaxCompactionBytes         int64   // Max bytes per compaction

	// Size-tiered / Universal settings
	MinMergeWidth               int     // Min SSTables to merge
	MaxMergeWidth               int     // Max SSTables to merge
	SizeRatio                   float64 // Size ratio for grouping
	MaxSizeAmplificationPercent int     // Trigger compaction when space amplification exceeds this
	MaxSortedRuns               int     // Max number of sorted runs

	// FIFO settings
	TTL                   time.Duration // Delete files older than this
	MaxTableFilesSizeFIFO int64         // Max total size before deletion
}

// DefaultCompactionConfig returns default compaction configuration.
func DefaultCompactionConfig() *CompactionConfig {
	return &CompactionConfig{
		Strategy:                    LeveledCompaction,
		MaxLevels:                   7,
		Level0FileNumTrigger:        4,
		Level0SlowdownTrigger:       8,
		Level0StopTrigger:           12,
		MaxBytesForLevelBase:        256 * 1024 * 1024, // 256MB
		MaxBytesForLevelMultiplier:  10,
		TargetFileSizeBase:          64 * 1024 * 1024, // 64MB
		TargetFileSizeMultiplier:    1,
		MaxCompactionBytes:          512 * 1024 * 1024, // 512MB
		MinMergeWidth:               4,
		MaxMergeWidth:               32,
		SizeRatio:                   1.2,
		MaxSizeAmplificationPercent: 200,
		MaxSortedRuns:               0,                  // Use Level0FileNumTrigger
		TTL:                         0,                  // No TTL by default
		MaxTableFilesSizeFIFO:       1024 * 1024 * 1024, // 1GB
	}
}

// CompactionStats tracks compaction metrics.
type CompactionStats struct {
	CompactionsRun       uint64
	BytesCompacted       uint64
	BytesWritten         uint64
	FilesCompacted       uint64
	FilesCreated         uint64
	CompactionTimeMs     uint64
	Level0Compactions    uint64
	LevelNCompactions    uint64
	SizeRatioCompactions uint64
	TTLCompactions       uint64
}

// =============================================================================
// COMPACTION STRATEGY INTERFACE
// =============================================================================

// CompactionStrategy defines the interface for compaction algorithms.
type CompactionStrategy interface {
	// Name returns the strategy name.
	Name() string

	// PickCompaction selects SSTables to compact.
	// Returns nil if no compaction needed.
	PickCompaction(lm *LevelManager) *CompactionTask

	// ShouldTriggerCompaction checks if compaction should run.
	ShouldTriggerCompaction(lm *LevelManager) bool
}

// CompactionTask represents a compaction job.
type CompactionTask struct {
	Level       int                      // Source level (-1 for size-tiered)
	TargetLevel int                      // Target level
	Inputs      []SSTableReaderInterface // SSTables to compact
	IsManual    bool                     // Manual compaction request
}

// CreateCompactionStrategy creates a strategy based on config.
func CreateCompactionStrategy(config *CompactionConfig) CompactionStrategy {
	switch config.Strategy {
	case LeveledCompaction:
		return NewLeveledStrategy(config)
	case SizeTieredCompaction:
		return NewSizeTieredStrategy(config)
	case UniversalCompaction:
		return NewUniversalStrategy(config)
	case FIFOCompaction:
		return NewFIFOStrategy(config)
	default:
		return NewLeveledStrategy(config)
	}
}

// =============================================================================
// LEVELED COMPACTION STRATEGY
// =============================================================================

// LeveledStrategy implements leveled compaction (RocksDB default).
type LeveledStrategy struct {
	config *CompactionConfig
}

// NewLeveledStrategy creates a new leveled compaction strategy.
func NewLeveledStrategy(config *CompactionConfig) *LeveledStrategy {
	return &LeveledStrategy{config: config}
}

func (s *LeveledStrategy) Name() string {
	return "Leveled"
}

func (s *LeveledStrategy) ShouldTriggerCompaction(lm *LevelManager) bool {
	// Check L0 file count
	if lm.LevelFileCount(0) >= s.config.Level0FileNumTrigger {
		return true
	}

	// Check other levels
	for level := 1; level < lm.MaxLevels()-1; level++ {
		if s.levelScore(lm, level) >= 1.0 {
			return true
		}
	}

	return false
}

func (s *LeveledStrategy) levelScore(lm *LevelManager, level int) float64 {
	if level == 0 {
		return float64(lm.LevelFileCount(0)) / float64(s.config.Level0FileNumTrigger)
	}

	maxBytes := s.maxBytesForLevel(level)
	if maxBytes <= 0 {
		return 0
	}
	return float64(lm.LevelSize(level)) / float64(maxBytes)
}

func (s *LeveledStrategy) maxBytesForLevel(level int) int64 {
	if level == 0 {
		return 0 // L0 uses file count, not size
	}
	result := s.config.MaxBytesForLevelBase
	for i := 1; i < level; i++ {
		result = int64(float64(result) * s.config.MaxBytesForLevelMultiplier)
	}
	return result
}

func (s *LeveledStrategy) PickCompaction(lm *LevelManager) *CompactionTask {
	// Priority 1: Compact L0 if too many files
	if lm.LevelFileCount(0) >= s.config.Level0FileNumTrigger {
		return s.pickL0Compaction(lm)
	}

	// Priority 2: Find level with highest score
	var bestLevel int = -1
	var bestScore float64 = 0

	for level := 1; level < lm.MaxLevels()-1; level++ {
		score := s.levelScore(lm, level)
		if score > bestScore {
			bestScore = score
			bestLevel = level
		}
	}

	if bestLevel >= 0 && bestScore >= 1.0 {
		return s.pickLevelCompaction(lm, bestLevel)
	}

	return nil
}

func (s *LeveledStrategy) pickL0Compaction(lm *LevelManager) *CompactionTask {
	l0Files := lm.GetLevel(0)
	if len(l0Files) == 0 {
		return nil
	}

	// Get non-compacting L0 files
	var inputs []SSTableReaderInterface
	var smallest, largest []byte

	for _, sst := range l0Files {
		if lm.IsCompacting(sst) {
			continue
		}
		inputs = append(inputs, sst)

		if smallest == nil || compareBytesLess(sst.FirstKey(), smallest) {
			smallest = sst.FirstKey()
		}
		if largest == nil || compareBytesLess(largest, sst.LastKey()) {
			largest = sst.LastKey()
		}
	}

	if len(inputs) == 0 {
		return nil
	}

	// Find overlapping L1 files
	l1Overlapping := lm.GetOverlappingSSTables(1, smallest, largest)
	inputs = append(inputs, l1Overlapping...)

	return &CompactionTask{
		Level:       0,
		TargetLevel: 1,
		Inputs:      inputs,
	}
}

func (s *LeveledStrategy) pickLevelCompaction(lm *LevelManager, level int) *CompactionTask {
	levelFiles := lm.GetLevel(level)
	if len(levelFiles) == 0 {
		return nil
	}

	// Pick the first non-compacting file
	var picked SSTableReaderInterface
	for _, sst := range levelFiles {
		if !lm.IsCompacting(sst) {
			picked = sst
			break
		}
	}

	if picked == nil {
		return nil
	}

	inputs := []SSTableReaderInterface{picked}

	// Find overlapping files in next level
	nextLevelOverlapping := lm.GetOverlappingSSTables(level+1, picked.FirstKey(), picked.LastKey())
	inputs = append(inputs, nextLevelOverlapping...)

	return &CompactionTask{
		Level:       level,
		TargetLevel: level + 1,
		Inputs:      inputs,
	}
}

// =============================================================================
// SIZE-TIERED COMPACTION STRATEGY
// =============================================================================

// SizeTieredStrategy implements size-tiered compaction (Cassandra default).
type SizeTieredStrategy struct {
	config *CompactionConfig
}

// NewSizeTieredStrategy creates a new size-tiered compaction strategy.
func NewSizeTieredStrategy(config *CompactionConfig) *SizeTieredStrategy {
	return &SizeTieredStrategy{config: config}
}

func (s *SizeTieredStrategy) Name() string {
	return "SizeTiered"
}

func (s *SizeTieredStrategy) ShouldTriggerCompaction(lm *LevelManager) bool {
	buckets := s.groupBySize(lm.GetAllSSTables())
	for _, bucket := range buckets {
		if len(bucket) >= s.config.MinMergeWidth {
			return true
		}
	}
	return false
}

func (s *SizeTieredStrategy) groupBySize(ssts []SSTableReaderInterface) [][]SSTableReaderInterface {
	if len(ssts) == 0 {
		return nil
	}

	// Sort by size
	sorted := make([]SSTableReaderInterface, len(ssts))
	copy(sorted, ssts)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Stats().Size < sorted[j].Stats().Size
	})

	var buckets [][]SSTableReaderInterface
	var currentBucket []SSTableReaderInterface
	var bucketMinSize int64

	for _, sst := range sorted {
		size := sst.Stats().Size
		if len(currentBucket) == 0 {
			currentBucket = []SSTableReaderInterface{sst}
			bucketMinSize = size
		} else if float64(size) <= float64(bucketMinSize)*s.config.SizeRatio {
			currentBucket = append(currentBucket, sst)
		} else {
			if len(currentBucket) > 0 {
				buckets = append(buckets, currentBucket)
			}
			currentBucket = []SSTableReaderInterface{sst}
			bucketMinSize = size
		}
	}

	if len(currentBucket) > 0 {
		buckets = append(buckets, currentBucket)
	}

	return buckets
}

func (s *SizeTieredStrategy) PickCompaction(lm *LevelManager) *CompactionTask {
	allSSTs := lm.GetAllSSTables()

	// Filter out compacting SSTables
	var available []SSTableReaderInterface
	for _, sst := range allSSTs {
		if !lm.IsCompacting(sst) {
			available = append(available, sst)
		}
	}

	buckets := s.groupBySize(available)

	// Find bucket with enough files to compact
	for _, bucket := range buckets {
		if len(bucket) >= s.config.MinMergeWidth {
			inputs := bucket
			if len(inputs) > s.config.MaxMergeWidth {
				inputs = inputs[:s.config.MaxMergeWidth]
			}

			return &CompactionTask{
				Level:       -1, // Size-tiered doesn't use levels
				TargetLevel: 0,
				Inputs:      inputs,
			}
		}
	}

	return nil
}

// =============================================================================
// UNIVERSAL COMPACTION STRATEGY
// =============================================================================

// UniversalStrategy implements universal compaction (write-optimized).
type UniversalStrategy struct {
	config *CompactionConfig
}

// NewUniversalStrategy creates a new universal compaction strategy.
func NewUniversalStrategy(config *CompactionConfig) *UniversalStrategy {
	return &UniversalStrategy{config: config}
}

func (s *UniversalStrategy) Name() string {
	return "Universal"
}

func (s *UniversalStrategy) ShouldTriggerCompaction(lm *LevelManager) bool {
	allSSTs := lm.GetAllSSTables()

	maxRuns := s.config.MaxSortedRuns
	if maxRuns <= 0 {
		maxRuns = s.config.Level0FileNumTrigger
	}

	// Trigger 1: Too many sorted runs
	if len(allSSTs) >= maxRuns {
		return true
	}

	// Trigger 2: Space amplification too high
	if s.spaceAmplification(allSSTs) > s.config.MaxSizeAmplificationPercent {
		return true
	}

	return false
}

func (s *UniversalStrategy) spaceAmplification(ssts []SSTableReaderInterface) int {
	if len(ssts) <= 1 {
		return 0
	}

	var totalSize, largestSize int64
	for _, sst := range ssts {
		size := sst.Stats().Size
		totalSize += size
		if size > largestSize {
			largestSize = size
		}
	}

	if largestSize == 0 {
		return 0
	}

	return int((totalSize - largestSize) * 100 / largestSize)
}

func (s *UniversalStrategy) PickCompaction(lm *LevelManager) *CompactionTask {
	allSSTs := lm.GetAllSSTables()

	// Filter out compacting SSTables
	var available []SSTableReaderInterface
	for _, sst := range allSSTs {
		if !lm.IsCompacting(sst) {
			available = append(available, sst)
		}
	}

	if len(available) < 2 {
		return nil
	}

	// Sort by path (oldest first)
	sort.Slice(available, func(i, j int) bool {
		return available[i].Path() < available[j].Path()
	})

	// Strategy 1: Size amplification reduction
	if s.spaceAmplification(available) > s.config.MaxSizeAmplificationPercent {
		return &CompactionTask{
			Level:       -1,
			TargetLevel: 0,
			Inputs:      available,
		}
	}

	// Strategy 2: Size ratio compaction
	var inputs []SSTableReaderInterface
	for i := 0; i < len(available)-1; i++ {
		if len(inputs) == 0 {
			inputs = append(inputs, available[i])
		}

		currentSize := available[i].Stats().Size
		nextSize := available[i+1].Stats().Size

		ratio := float64(nextSize) / float64(currentSize)
		if ratio <= s.config.SizeRatio && ratio >= 1/s.config.SizeRatio {
			inputs = append(inputs, available[i+1])
		} else if len(inputs) >= s.config.MinMergeWidth {
			break
		} else {
			inputs = []SSTableReaderInterface{}
		}
	}

	if len(inputs) >= s.config.MinMergeWidth {
		if len(inputs) > s.config.MaxMergeWidth {
			inputs = inputs[:s.config.MaxMergeWidth]
		}
		return &CompactionTask{
			Level:       -1,
			TargetLevel: 0,
			Inputs:      inputs,
		}
	}

	// Strategy 3: If too many files, compact oldest ones
	maxRuns := s.config.MaxSortedRuns
	if maxRuns <= 0 {
		maxRuns = s.config.Level0FileNumTrigger
	}
	if len(available) >= maxRuns {
		count := s.config.MinMergeWidth
		if count > len(available) {
			count = len(available)
		}
		return &CompactionTask{
			Level:       -1,
			TargetLevel: 0,
			Inputs:      available[:count],
		}
	}

	return nil
}

// =============================================================================
// FIFO COMPACTION STRATEGY
// =============================================================================

// FIFOStrategy implements FIFO compaction (time-series optimized).
type FIFOStrategy struct {
	config *CompactionConfig
}

// NewFIFOStrategy creates a new FIFO compaction strategy.
func NewFIFOStrategy(config *CompactionConfig) *FIFOStrategy {
	return &FIFOStrategy{config: config}
}

func (s *FIFOStrategy) Name() string {
	return "FIFO"
}

func (s *FIFOStrategy) ShouldTriggerCompaction(lm *LevelManager) bool {
	// Check total size limit
	if lm.TotalSize() > s.config.MaxTableFilesSizeFIFO {
		return true
	}

	// Check TTL if configured
	if s.config.TTL > 0 {
		allSSTs := lm.GetAllSSTables()
		now := time.Now()
		for _, sst := range allSSTs {
			stats := sst.Stats()
			// Use minTS as creation time approximation
			createdAt := time.Unix(0, stats.MinTS)
			if createdAt.Add(s.config.TTL).Before(now) {
				return true
			}
		}
	}

	return false
}

func (s *FIFOStrategy) PickCompaction(lm *LevelManager) *CompactionTask {
	allSSTs := lm.GetAllSSTables()

	// Filter out compacting SSTables
	var available []SSTableReaderInterface
	for _, sst := range allSSTs {
		if !lm.IsCompacting(sst) {
			available = append(available, sst)
		}
	}

	if len(available) == 0 {
		return nil
	}

	// Sort by path (oldest first)
	sort.Slice(available, func(i, j int) bool {
		return available[i].Path() < available[j].Path()
	})

	var toDelete []SSTableReaderInterface

	// Strategy 1: TTL-based deletion
	if s.config.TTL > 0 {
		now := time.Now()
		for _, sst := range available {
			stats := sst.Stats()
			createdAt := time.Unix(0, stats.MinTS)
			if createdAt.Add(s.config.TTL).Before(now) {
				toDelete = append(toDelete, sst)
			}
		}
	}

	// Strategy 2: Size-based deletion
	if len(toDelete) == 0 && lm.TotalSize() > s.config.MaxTableFilesSizeFIFO {
		currentSize := lm.TotalSize()
		targetSize := int64(float64(s.config.MaxTableFilesSizeFIFO) * 0.9)

		for _, sst := range available {
			if currentSize <= targetSize {
				break
			}
			toDelete = append(toDelete, sst)
			currentSize -= sst.Stats().Size
		}
	}

	if len(toDelete) > 0 {
		return &CompactionTask{
			Level:       -1,
			TargetLevel: -1, // -1 indicates deletion, not merge
			Inputs:      toDelete,
		}
	}

	return nil
}

// =============================================================================
// COMPACTION EXECUTOR
// =============================================================================

// CompactionExecutor runs compaction tasks.
type CompactionExecutor struct {
	levelManager *LevelManager
	strategy     CompactionStrategy
	running      atomic.Bool
	stopCh       chan struct{}
	wg           sync.WaitGroup
	mu           sync.Mutex
}

// NewCompactionExecutor creates a new compaction executor.
func NewCompactionExecutor(lm *LevelManager, strategy CompactionStrategy) *CompactionExecutor {
	return &CompactionExecutor{
		levelManager: lm,
		strategy:     strategy,
		stopCh:       make(chan struct{}),
	}
}

// Start begins background compaction.
func (ce *CompactionExecutor) Start() {
	if ce.running.Swap(true) {
		return // Already running
	}

	ce.wg.Add(1)
	go ce.runCompactionLoop()
}

// Stop stops background compaction.
func (ce *CompactionExecutor) Stop() {
	if !ce.running.Swap(false) {
		return // Not running
	}

	close(ce.stopCh)
	ce.wg.Wait()
}

func (ce *CompactionExecutor) runCompactionLoop() {
	defer ce.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ce.stopCh:
			return
		case <-ticker.C:
			ce.maybeRunCompaction()
		}
	}
}

func (ce *CompactionExecutor) maybeRunCompaction() {
	ce.mu.Lock()
	defer ce.mu.Unlock()

	if !ce.strategy.ShouldTriggerCompaction(ce.levelManager) {
		return
	}

	task := ce.strategy.PickCompaction(ce.levelManager)
	if task == nil {
		return
	}

	ce.executeCompaction(task)
}

// TriggerCompaction manually triggers compaction.
func (ce *CompactionExecutor) TriggerCompaction() error {
	ce.mu.Lock()
	defer ce.mu.Unlock()

	task := ce.strategy.PickCompaction(ce.levelManager)
	if task == nil {
		return nil
	}

	task.IsManual = true
	return ce.executeCompaction(task)
}

func (ce *CompactionExecutor) executeCompaction(task *CompactionTask) error {
	if len(task.Inputs) == 0 {
		return nil
	}

	startTime := time.Now()

	// Mark inputs as being compacted
	ce.levelManager.MarkCompacting(task.Inputs)
	defer ce.levelManager.UnmarkCompacting(task.Inputs)

	// FIFO deletion (no merge needed)
	if task.TargetLevel == -1 {
		return ce.executeFIFODeletion(task)
	}

	// Merge and create new SSTable(s)
	newSSTs, err := ce.mergeInputs(task)
	if err != nil {
		return fmt.Errorf("compaction merge failed: %w", err)
	}

	// Add new SSTables to level manager
	for _, sst := range newSSTs {
		ce.levelManager.AddSSTable(task.TargetLevel, sst)
	}

	// Remove old SSTables
	for _, sst := range task.Inputs {
		level := ce.findSSTableLevel(sst)
		ce.levelManager.RemoveSSTable(level, sst)
		sst.Close()
		sst.MarkForDeletion()
	}

	// Update stats
	elapsed := time.Since(startTime)
	stats := ce.levelManager.Stats()
	atomic.AddUint64(&stats.CompactionsRun, 1)
	atomic.AddUint64(&stats.FilesCompacted, uint64(len(task.Inputs)))
	atomic.AddUint64(&stats.FilesCreated, uint64(len(newSSTs)))
	atomic.AddUint64(&stats.CompactionTimeMs, uint64(elapsed.Milliseconds()))

	if task.Level == 0 {
		atomic.AddUint64(&stats.Level0Compactions, 1)
	} else {
		atomic.AddUint64(&stats.LevelNCompactions, 1)
	}

	log.Debug("[COMPACTION] Complete: %d inputs → %d outputs, L%d → L%d, took %v",
		len(task.Inputs), len(newSSTs), task.Level, task.TargetLevel, elapsed)

	return nil
}

func (ce *CompactionExecutor) findSSTableLevel(sst SSTableReaderInterface) int {
	for level := 0; level < ce.levelManager.MaxLevels(); level++ {
		for _, s := range ce.levelManager.GetLevel(level) {
			if s.Path() == sst.Path() {
				return level
			}
		}
	}
	return 0
}

func (ce *CompactionExecutor) executeFIFODeletion(task *CompactionTask) error {
	var deletedSize int64
	for _, sst := range task.Inputs {
		level := ce.findSSTableLevel(sst)
		ce.levelManager.RemoveSSTable(level, sst)
		deletedSize += sst.Stats().Size
		sst.Close()
		os.Remove(sst.Path())
	}

	atomic.AddUint64(&ce.levelManager.Stats().TTLCompactions, 1)
	log.Debug("[COMPACTION] FIFO deletion: removed %d files (%s)", len(task.Inputs), formatBytes(deletedSize))

	return nil
}

func (ce *CompactionExecutor) mergeInputs(task *CompactionTask) ([]SSTableReaderInterface, error) {
	if len(task.Inputs) == 0 {
		return nil, nil
	}

	// Create iterators for all inputs
	var iters []Iterator
	for _, sst := range task.Inputs {
		iters = append(iters, sst.Iterator())
	}

	// Create merge iterator
	mergeIter := newMergeIterator(iters)
	defer mergeIter.Close()

	// Collect all entries
	var entries []*Entry
	for mergeIter.Next() {
		entry := mergeIter.Entry()
		if entry != nil {
			// Make a copy
			entryCopy := &Entry{
				Key:       append([]byte{}, entry.Key...),
				Value:     append([]byte{}, entry.Value...),
				Timestamp: entry.Timestamp,
				Tombstone: entry.Tombstone,
				TTL:       entry.TTL,
			}
			entries = append(entries, entryCopy)
		}
	}

	if err := mergeIter.Error(); err != nil {
		return nil, err
	}

	if len(entries) == 0 {
		return nil, nil
	}

	// Write new SSTable(s)
	var newSSTs []SSTableReaderInterface
	config := ce.levelManager.Config()
	targetFileSize := config.TargetFileSizeBase

	var currentEntries []*Entry
	var currentSize int64

	flushEntries := func() error {
		if len(currentEntries) == 0 {
			return nil
		}

		fileNum := ce.levelManager.GetNextFileNumber()
		filename := filepath.Join(ce.levelManager.Dir(), fmt.Sprintf("%016d.sst", fileNum))

		writer, err := NewSSTableWriter(filename, ssTableBlockSize, uint64(len(currentEntries)))
		if err != nil {
			return err
		}

		for _, entry := range currentEntries {
			if err := writer.Add(entry); err != nil {
				writer.Close()
				return err
			}
		}

		if err := writer.Close(); err != nil {
			return err
		}

		reader, err := OpenSSTable(filename, ce.levelManager.BlockCache())
		if err != nil {
			return err
		}

		newSSTs = append(newSSTs, reader)
		atomic.AddUint64(&ce.levelManager.Stats().BytesWritten, uint64(reader.Stats().Size))

		currentEntries = nil
		currentSize = 0
		return nil
	}

	maxLevel := ce.levelManager.MaxLevels() - 1
	for _, entry := range entries {
		// Skip tombstones at the bottom level
		if entry.Tombstone && task.TargetLevel == maxLevel {
			continue
		}

		// Skip expired entries
		if entry.IsExpired() {
			continue
		}

		currentEntries = append(currentEntries, entry)
		currentSize += entry.Size()

		if currentSize >= targetFileSize {
			if err := flushEntries(); err != nil {
				return nil, err
			}
		}
	}

	// Flush remaining entries
	if err := flushEntries(); err != nil {
		return nil, err
	}

	return newSSTs, nil
}

// Strategy returns the current compaction strategy.
func (ce *CompactionExecutor) Strategy() CompactionStrategy {
	return ce.strategy
}

// Helper function for byte comparison
func compareBytesLess(a, b []byte) bool {
	return string(a) < string(b)
}
