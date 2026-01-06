// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// LevelManager manages SSTables across multiple levels in an LSM-tree.
// Level 0 contains freshly flushed memtables (may have overlapping key ranges).
// Levels 1+ contain non-overlapping, sorted SSTables.
type LevelManager struct {
	mu           sync.RWMutex
	levels       [][]SSTableReaderInterface // levels[0] = L0, levels[1] = L1, etc.
	maxLevels    int
	config       *CompactionConfig
	stats        *CompactionStats
	nextFileNum  uint64
	dir          string
	beingCompact map[string]bool // SSTable paths being compacted
	blockCache   *BlockCache
}

// LeveledSSTableInfo contains metadata about an SSTable in the level manager.
type LeveledSSTableInfo struct {
	Reader      SSTableReaderInterface
	Level       int
	FileSize    int64
	SmallestKey []byte
	LargestKey  []byte
	CreatedAt   time.Time
}

// NewLevelManager creates a new level manager.
func NewLevelManager(dir string, config *CompactionConfig, cache *BlockCache) *LevelManager {
	if config == nil {
		config = DefaultCompactionConfig()
	}

	lm := &LevelManager{
		levels:       make([][]SSTableReaderInterface, config.MaxLevels),
		maxLevels:    config.MaxLevels,
		config:       config,
		stats:        &CompactionStats{},
		nextFileNum:  1,
		dir:          dir,
		beingCompact: make(map[string]bool),
		blockCache:   cache,
	}

	for i := range lm.levels {
		lm.levels[i] = make([]SSTableReaderInterface, 0)
	}

	return lm
}

// AddSSTable adds an SSTable to a specific level.
func (lm *LevelManager) AddSSTable(level int, sst SSTableReaderInterface) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	if level < 0 || level >= lm.maxLevels {
		level = 0
	}

	lm.levels[level] = append(lm.levels[level], sst)

	// Keep L0 sorted by file number (newest first based on path)
	if level == 0 {
		sort.Slice(lm.levels[0], func(i, j int) bool {
			return lm.levels[0][i].Path() > lm.levels[0][j].Path()
		})
	} else {
		// Keep other levels sorted by smallest key
		sort.Slice(lm.levels[level], func(i, j int) bool {
			return bytes.Compare(lm.levels[level][i].FirstKey(), lm.levels[level][j].FirstKey()) < 0
		})
	}
}

// RemoveSSTable removes an SSTable from a level.
func (lm *LevelManager) RemoveSSTable(level int, sst SSTableReaderInterface) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	if level < 0 || level >= lm.maxLevels {
		return
	}

	for i, s := range lm.levels[level] {
		if s.Path() == sst.Path() {
			lm.levels[level] = append(lm.levels[level][:i], lm.levels[level][i+1:]...)
			break
		}
	}
}

// GetLevel returns SSTables at a specific level.
func (lm *LevelManager) GetLevel(level int) []SSTableReaderInterface {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	if level < 0 || level >= lm.maxLevels {
		return nil
	}

	result := make([]SSTableReaderInterface, len(lm.levels[level]))
	copy(result, lm.levels[level])
	return result
}

// GetAllSSTables returns all SSTables across all levels (L0 first, then L1, etc.).
func (lm *LevelManager) GetAllSSTables() []SSTableReaderInterface {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	var result []SSTableReaderInterface
	for _, level := range lm.levels {
		result = append(result, level...)
	}
	return result
}

// LevelSize returns total size of a level in bytes.
func (lm *LevelManager) LevelSize(level int) int64 {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	if level < 0 || level >= lm.maxLevels {
		return 0
	}

	var size int64
	for _, sst := range lm.levels[level] {
		stats := sst.Stats()
		size += stats.Size
	}
	return size
}

// LevelFileCount returns number of files at a level.
func (lm *LevelManager) LevelFileCount(level int) int {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	if level < 0 || level >= lm.maxLevels {
		return 0
	}
	return len(lm.levels[level])
}

// TotalSize returns total size across all levels.
func (lm *LevelManager) TotalSize() int64 {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	var size int64
	for _, level := range lm.levels {
		for _, sst := range level {
			stats := sst.Stats()
			size += stats.Size
		}
	}
	return size
}

// TotalFileCount returns total number of files across all levels.
func (lm *LevelManager) TotalFileCount() int {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	count := 0
	for _, level := range lm.levels {
		count += len(level)
	}
	return count
}

// GetNextFileNumber returns and increments the next file number.
func (lm *LevelManager) GetNextFileNumber() uint64 {
	return atomic.AddUint64(&lm.nextFileNum, 1) - 1
}

// SetNextFileNumber sets the next file number (used during recovery).
func (lm *LevelManager) SetNextFileNumber(num uint64) {
	atomic.StoreUint64(&lm.nextFileNum, num)
}

// MarkCompacting marks SSTables as being compacted.
func (lm *LevelManager) MarkCompacting(ssts []SSTableReaderInterface) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, sst := range ssts {
		lm.beingCompact[sst.Path()] = true
	}
}

// UnmarkCompacting removes compacting mark from SSTables.
func (lm *LevelManager) UnmarkCompacting(ssts []SSTableReaderInterface) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, sst := range ssts {
		delete(lm.beingCompact, sst.Path())
	}
}

// IsCompacting checks if an SSTable is being compacted.
func (lm *LevelManager) IsCompacting(sst SSTableReaderInterface) bool {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return lm.beingCompact[sst.Path()]
}

// GetOverlappingSSTables finds SSTables that overlap with given key range.
func (lm *LevelManager) GetOverlappingSSTables(level int, smallest, largest []byte) []SSTableReaderInterface {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	if level < 0 || level >= lm.maxLevels {
		return nil
	}

	var result []SSTableReaderInterface
	for _, sst := range lm.levels[level] {
		if lm.beingCompact[sst.Path()] {
			continue
		}
		// Check overlap: sst.largest >= smallest AND sst.smallest <= largest
		if bytes.Compare(sst.LastKey(), smallest) >= 0 &&
			bytes.Compare(sst.FirstKey(), largest) <= 0 {
			result = append(result, sst)
		}
	}
	return result
}

// Get searches for a key across all levels.
// Returns the entry and the level it was found at, or nil if not found.
func (lm *LevelManager) Get(key []byte) (*Entry, int, error) {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	// Search L0 first (may have overlapping files, check all)
	for _, sst := range lm.levels[0] {
		if bytes.Compare(key, sst.FirstKey()) < 0 || bytes.Compare(key, sst.LastKey()) > 0 {
			continue
		}
		entry, err := sst.Get(key)
		if err != nil {
			continue
		}
		if entry != nil {
			return entry, 0, nil
		}
	}

	// Search L1+ (non-overlapping files, can use binary search)
	for level := 1; level < lm.maxLevels; level++ {
		levelSSTs := lm.levels[level]
		if len(levelSSTs) == 0 {
			continue
		}

		// Binary search to find the SSTable that might contain the key
		idx := sort.Search(len(levelSSTs), func(i int) bool {
			return bytes.Compare(levelSSTs[i].LastKey(), key) >= 0
		})

		if idx < len(levelSSTs) {
			sst := levelSSTs[idx]
			if bytes.Compare(key, sst.FirstKey()) >= 0 {
				entry, err := sst.Get(key)
				if err != nil {
					continue
				}
				if entry != nil {
					return entry, level, nil
				}
			}
		}
	}

	return nil, -1, nil
}

// LevelInfo contains statistics about a level.
type LevelInfo struct {
	Level       int
	FileCount   int
	TotalSize   int64
	Score       float64 // Compaction priority score
	TargetSize  int64   // Target size for this level
	Compacting  int     // Number of files being compacted
}

// GetLevelInfo returns detailed information about all levels.
func (lm *LevelManager) GetLevelInfo() []LevelInfo {
	lm.mu.RLock()
	defer lm.mu.RUnlock()

	result := make([]LevelInfo, lm.maxLevels)
	for level := 0; level < lm.maxLevels; level++ {
		info := LevelInfo{
			Level:      level,
			FileCount:  len(lm.levels[level]),
			TargetSize: lm.targetSizeForLevel(level),
		}

		compacting := 0
		for _, sst := range lm.levels[level] {
			stats := sst.Stats()
			info.TotalSize += stats.Size
			if lm.beingCompact[sst.Path()] {
				compacting++
			}
		}
		info.Compacting = compacting

		// Calculate score
		if level == 0 {
			info.Score = float64(info.FileCount) / float64(lm.config.Level0FileNumTrigger)
		} else if info.TargetSize > 0 {
			info.Score = float64(info.TotalSize) / float64(info.TargetSize)
		}

		result[level] = info
	}
	return result
}

// targetSizeForLevel calculates the target size for a level.
func (lm *LevelManager) targetSizeForLevel(level int) int64 {
	if level == 0 {
		return 0 // L0 uses file count, not size
	}
	result := lm.config.MaxBytesForLevelBase
	for i := 1; i < level; i++ {
		result = int64(float64(result) * lm.config.MaxBytesForLevelMultiplier)
	}
	return result
}

// Stats returns compaction statistics.
func (lm *LevelManager) Stats() *CompactionStats {
	return lm.stats
}

// Config returns the compaction configuration.
func (lm *LevelManager) Config() *CompactionConfig {
	return lm.config
}

// MaxLevels returns the maximum number of levels.
func (lm *LevelManager) MaxLevels() int {
	return lm.maxLevels
}

// Dir returns the SSTable directory.
func (lm *LevelManager) Dir() string {
	return lm.dir
}

// BlockCache returns the block cache.
func (lm *LevelManager) BlockCache() *BlockCache {
	return lm.blockCache
}

// PrintLevelInfo prints level information for debugging.
func (lm *LevelManager) PrintLevelInfo() {
	infos := lm.GetLevelInfo()
	fmt.Println("Level Manager Status:")
	fmt.Println("=====================")
	for _, info := range infos {
		if info.FileCount > 0 || info.Level < 3 {
			fmt.Printf("L%d: %d files, %s, score=%.2f, target=%s\n",
				info.Level,
				info.FileCount,
				formatBytes(info.TotalSize),
				info.Score,
				formatBytes(info.TargetSize))
		}
	}
}

// formatBytes formats bytes as human-readable string.
func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

// Close closes all SSTables managed by the level manager.
func (lm *LevelManager) Close() error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	for level := 0; level < lm.maxLevels; level++ {
		for _, sst := range lm.levels[level] {
			sst.Close()
		}
		lm.levels[level] = nil
	}
	return nil
}
