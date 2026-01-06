// Package backup provides backup and restore functionality for the key-value store.
package backup

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gharabakloo/kvstore/pkg/log"
)

const (
	BackupMagic   = 0x4B56424B // "KVBK"
	BackupVersion = 1

	// Compression types
	CompressionNone = 0
	CompressionGzip = 1
)

var (
	ErrInvalidBackup     = errors.New("invalid backup file")
	ErrBackupCorrupt     = errors.New("backup file is corrupt")
	ErrVersionMismatch   = errors.New("backup version mismatch")
	ErrBackupInProgress  = errors.New("backup already in progress")
	ErrRestoreInProgress = errors.New("restore already in progress")
	ErrChecksumMismatch  = errors.New("checksum mismatch")
)

// BackupHeader contains metadata about the backup.
type BackupHeader struct {
	Magic       uint32    `json:"magic"`
	Version     uint32    `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	NodeID      string    `json:"node_id"`
	EntryCount  int64     `json:"entry_count"`
	DataSize    int64     `json:"data_size"`
	Compression uint8     `json:"compression"`
	Checksum    string    `json:"checksum"` // SHA256 of data section
}

// BackupEntry represents a single key-value entry in the backup.
type BackupEntry struct {
	Key       []byte `json:"key"`
	Value     []byte `json:"value"`
	Timestamp int64  `json:"timestamp"`
	TTL       int64  `json:"ttl,omitempty"`
}

// BackupOptions configures backup behavior.
type BackupOptions struct {
	Compression    bool   // Enable gzip compression
	OutputPath     string // Output file path
	IncludeExpired bool   // Include expired entries
}

// RestoreOptions configures restore behavior.
type RestoreOptions struct {
	InputPath      string // Input file path
	OverwriteNewer bool   // Overwrite entries with newer timestamps
	DryRun         bool   // Validate without actually restoring
}

// BackupStats holds statistics about a backup operation.
type BackupStats struct {
	StartTime    time.Time     `json:"start_time"`
	EndTime      time.Time     `json:"end_time"`
	Duration     time.Duration `json:"duration"`
	EntryCount   int64         `json:"entry_count"`
	BytesWritten int64         `json:"bytes_written"`
	Compression  string        `json:"compression"`
	Checksum     string        `json:"checksum"`
	OutputPath   string        `json:"output_path"`
}

// RestoreStats holds statistics about a restore operation.
type RestoreStats struct {
	StartTime      time.Time     `json:"start_time"`
	EndTime        time.Time     `json:"end_time"`
	Duration       time.Duration `json:"duration"`
	EntryCount     int64         `json:"entry_count"`
	BytesRead      int64         `json:"bytes_read"`
	EntriesAdded   int64         `json:"entries_added"`
	EntriesSkipped int64         `json:"entries_skipped"`
	Compression    string        `json:"compression"`
	InputPath      string        `json:"input_path"`
}

// BackupProgress tracks backup/restore progress.
type BackupProgress struct {
	Operation    string    `json:"operation"` // "backup" or "restore"
	InProgress   bool      `json:"in_progress"`
	StartTime    time.Time `json:"start_time,omitempty"`
	EntriesTotal int64     `json:"entries_total"`
	EntriesDone  int64     `json:"entries_done"`
	BytesDone    int64     `json:"bytes_done"`
	Percentage   float64   `json:"percentage"`
	Error        string    `json:"error,omitempty"`
}

// DataSource interface for reading all entries.
type DataSource interface {
	AllEntries() ([]*Entry, error)
}

// StreamingDataSource extends DataSource with streaming capabilities.
// Implementations should use this for large datasets to avoid memory issues.
type StreamingDataSource interface {
	DataSource
	// StreamAllEntries calls the callback for each entry.
	// Returns error if iteration fails or callback returns error.
	StreamAllEntries(callback func(*Entry) error) error
}

// DataSink interface for writing entries.
type DataSink interface {
	PutWithTimestamp(key, value []byte, timestamp int64) error
}

// Entry represents a storage entry (matches storage.Entry).
type Entry struct {
	Key       []byte
	Value     []byte
	Timestamp int64
	Tombstone bool
	TTL       int64
}

// Manager handles backup and restore operations.
type Manager struct {
	mu       sync.Mutex
	nodeID   string
	dataDir  string
	progress atomic.Value // *BackupProgress
}

// NewManager creates a new backup manager.
func NewManager(nodeID, dataDir string) *Manager {
	m := &Manager{
		nodeID:  nodeID,
		dataDir: dataDir,
	}
	m.progress.Store(&BackupProgress{})
	return m
}

// Progress returns current operation progress.
func (m *Manager) Progress() *BackupProgress {
	return m.progress.Load().(*BackupProgress)
}

// Backup creates a backup of all data.
func (m *Manager) Backup(source DataSource, opts BackupOptions) (*BackupStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Check if operation in progress
	if m.Progress().InProgress {
		return nil, ErrBackupInProgress
	}

	// Use streaming backup if source supports it
	if streamingSource, ok := source.(StreamingDataSource); ok {
		return m.backupStreaming(streamingSource, opts)
	}

	// Fallback to loading all entries into memory
	return m.backupBatch(source, opts)
}

// backupStreaming creates a backup using streaming to minimize memory usage.
func (m *Manager) backupStreaming(source StreamingDataSource, opts BackupOptions) (*BackupStats, error) {
	stats := &BackupStats{
		StartTime:  time.Now(),
		OutputPath: opts.OutputPath,
	}

	log.Info("[BACKUP] Starting streaming backup to %s (compression=%v)", opts.OutputPath, opts.Compression)

	// Update progress
	m.updateProgress(&BackupProgress{
		Operation:  "backup",
		InProgress: true,
		StartTime:  stats.StartTime,
	})
	defer func() {
		m.updateProgress(&BackupProgress{InProgress: false})
	}()

	// Create output file
	file, err := os.Create(opts.OutputPath)
	if err != nil {
		return nil, fmt.Errorf("create backup file: %w", err)
	}
	defer file.Close()

	// Setup writer chain
	var writer io.Writer = file
	var gzWriter *gzip.Writer

	if opts.Compression {
		gzWriter = gzip.NewWriter(file)
		writer = gzWriter
		stats.Compression = "gzip"
	} else {
		stats.Compression = "none"
	}

	bufWriter := bufio.NewWriterSize(writer, 64*1024)
	hashWriter := sha256.New()
	multiWriter := io.MultiWriter(bufWriter, hashWriter)

	// Stream and write entries
	var bytesWritten int64
	var validEntries int64
	var totalEntries int64
	lenBuf := make([]byte, 4) // Reuse buffer

	err = source.StreamAllEntries(func(entry *Entry) error {
		totalEntries++

		// Skip tombstones
		if entry.Tombstone {
			return nil
		}

		// Skip expired if needed
		if !opts.IncludeExpired && isExpired(entry) {
			return nil
		}

		be := BackupEntry{
			Key:       entry.Key,
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
			TTL:       entry.TTL,
		}

		data, err := json.Marshal(be)
		if err != nil {
			return fmt.Errorf("marshal entry: %w", err)
		}

		// Write length-prefixed entry
		binary.BigEndian.PutUint32(lenBuf, uint32(len(data)))
		if _, err := multiWriter.Write(lenBuf); err != nil {
			return fmt.Errorf("write entry length: %w", err)
		}
		if _, err := multiWriter.Write(data); err != nil {
			return fmt.Errorf("write entry data: %w", err)
		}

		bytesWritten += int64(4 + len(data))
		validEntries++

		// Update progress periodically
		if validEntries%1000 == 0 {
			m.updateProgress(&BackupProgress{
				Operation:   "backup",
				InProgress:  true,
				StartTime:   stats.StartTime,
				EntriesDone: validEntries,
				BytesDone:   bytesWritten,
			})
		}

		// Log progress every 10000 entries
		if validEntries%10000 == 0 {
			log.Debug("[BACKUP] Progress: %d entries, %s written", validEntries, formatBytes(bytesWritten))
		}

		return nil
	})

	if err != nil {
		log.Error("[BACKUP] Streaming backup failed: %v", err)
		return nil, fmt.Errorf("stream entries: %w", err)
	}

	// Flush writers
	if err := bufWriter.Flush(); err != nil {
		return nil, fmt.Errorf("flush buffer: %w", err)
	}
	if gzWriter != nil {
		if err := gzWriter.Close(); err != nil {
			return nil, fmt.Errorf("close gzip: %w", err)
		}
	}

	stats.Checksum = fmt.Sprintf("%x", hashWriter.Sum(nil))
	stats.EntryCount = validEntries
	stats.BytesWritten = bytesWritten
	stats.EndTime = time.Now()
	stats.Duration = stats.EndTime.Sub(stats.StartTime)

	// Write header
	header := BackupHeader{
		Magic:       BackupMagic,
		Version:     BackupVersion,
		CreatedAt:   stats.StartTime,
		NodeID:      m.nodeID,
		EntryCount:  stats.EntryCount,
		DataSize:    bytesWritten,
		Compression: CompressionNone,
		Checksum:    stats.Checksum,
	}
	if opts.Compression {
		header.Compression = CompressionGzip
	}

	headerPath := opts.OutputPath + ".meta"
	headerData, _ := json.MarshalIndent(header, "", "  ")
	if err := os.WriteFile(headerPath, headerData, 0644); err != nil {
		return nil, fmt.Errorf("write header: %w", err)
	}

	log.Info("[BACKUP] Completed: %d entries, %s, took %v", stats.EntryCount, formatBytes(stats.BytesWritten), stats.Duration)
	return stats, nil
}

// backupBatch creates a backup by loading all entries into memory (legacy method).
func (m *Manager) backupBatch(source DataSource, opts BackupOptions) (*BackupStats, error) {
	stats := &BackupStats{
		StartTime:  time.Now(),
		OutputPath: opts.OutputPath,
	}

	log.Info("[BACKUP] Starting batch backup to %s (compression=%v)", opts.OutputPath, opts.Compression)

	// Update progress
	m.updateProgress(&BackupProgress{
		Operation:  "backup",
		InProgress: true,
		StartTime:  stats.StartTime,
	})
	defer func() {
		m.updateProgress(&BackupProgress{InProgress: false})
	}()

	// Get all entries
	entries, err := source.AllEntries()
	if err != nil {
		log.Error("[BACKUP] Failed to get entries: %v", err)
		return nil, fmt.Errorf("get entries: %w", err)
	}
	log.Debug("[BACKUP] Loaded %d entries into memory", len(entries))

	// Filter expired if needed
	if !opts.IncludeExpired {
		filtered := make([]*Entry, 0, len(entries))
		for _, e := range entries {
			if !isExpired(e) {
				filtered = append(filtered, e)
			}
		}
		entries = filtered
	}

	m.updateProgress(&BackupProgress{
		Operation:    "backup",
		InProgress:   true,
		StartTime:    stats.StartTime,
		EntriesTotal: int64(len(entries)),
	})

	// Create output file
	file, err := os.Create(opts.OutputPath)
	if err != nil {
		return nil, fmt.Errorf("create backup file: %w", err)
	}
	defer file.Close()

	// Setup writer chain
	var writer io.Writer = file
	var gzWriter *gzip.Writer

	if opts.Compression {
		gzWriter = gzip.NewWriter(file)
		writer = gzWriter
		stats.Compression = "gzip"
	} else {
		stats.Compression = "none"
	}

	bufWriter := bufio.NewWriterSize(writer, 64*1024)
	hashWriter := sha256.New()
	multiWriter := io.MultiWriter(bufWriter, hashWriter)

	// Write entries
	var bytesWritten int64
	var validEntries int64
	for i, entry := range entries {
		if entry.Tombstone {
			continue
		}

		be := BackupEntry{
			Key:       entry.Key,
			Value:     entry.Value,
			Timestamp: entry.Timestamp,
			TTL:       entry.TTL,
		}

		data, err := json.Marshal(be)
		if err != nil {
			return nil, fmt.Errorf("marshal entry: %w", err)
		}

		// Write length-prefixed entry
		lenBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(lenBuf, uint32(len(data)))
		if _, err := multiWriter.Write(lenBuf); err != nil {
			return nil, fmt.Errorf("write entry length: %w", err)
		}
		if _, err := multiWriter.Write(data); err != nil {
			return nil, fmt.Errorf("write entry data: %w", err)
		}

		bytesWritten += int64(4 + len(data))
		validEntries++

		// Update progress periodically
		if i%1000 == 0 {
			m.updateProgress(&BackupProgress{
				Operation:    "backup",
				InProgress:   true,
				StartTime:    stats.StartTime,
				EntriesTotal: int64(len(entries)),
				EntriesDone:  int64(i + 1),
				BytesDone:    bytesWritten,
				Percentage:   float64(i+1) / float64(len(entries)) * 100,
			})
		}
	}

	// Flush writers
	if err := bufWriter.Flush(); err != nil {
		return nil, fmt.Errorf("flush buffer: %w", err)
	}
	if gzWriter != nil {
		if err := gzWriter.Close(); err != nil {
			return nil, fmt.Errorf("close gzip: %w", err)
		}
	}

	stats.Checksum = fmt.Sprintf("%x", hashWriter.Sum(nil))
	stats.EntryCount = validEntries
	stats.BytesWritten = bytesWritten
	stats.EndTime = time.Now()
	stats.Duration = stats.EndTime.Sub(stats.StartTime)

	// Write header as a separate file
	header := BackupHeader{
		Magic:       BackupMagic,
		Version:     BackupVersion,
		CreatedAt:   stats.StartTime,
		NodeID:      m.nodeID,
		EntryCount:  stats.EntryCount,
		DataSize:    bytesWritten,
		Compression: CompressionNone,
		Checksum:    stats.Checksum,
	}
	if opts.Compression {
		header.Compression = CompressionGzip
	}

	headerPath := opts.OutputPath + ".meta"
	headerData, _ := json.MarshalIndent(header, "", "  ")
	if err := os.WriteFile(headerPath, headerData, 0644); err != nil {
		return nil, fmt.Errorf("write header: %w", err)
	}

	log.Info("[BACKUP] Completed: %d entries, %s, took %v", stats.EntryCount, formatBytes(stats.BytesWritten), stats.Duration)
	return stats, nil
}

// Restore restores data from a backup.
func (m *Manager) Restore(sink DataSink, opts RestoreOptions) (*RestoreStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.Progress().InProgress {
		return nil, ErrRestoreInProgress
	}

	stats := &RestoreStats{
		StartTime: time.Now(),
		InputPath: opts.InputPath,
	}

	log.Info("[RESTORE] Starting restore from %s (dryRun=%v)", opts.InputPath, opts.DryRun)

	m.updateProgress(&BackupProgress{
		Operation:  "restore",
		InProgress: true,
		StartTime:  stats.StartTime,
	})
	defer func() {
		m.updateProgress(&BackupProgress{InProgress: false})
	}()

	// Read header
	headerPath := opts.InputPath + ".meta"
	headerData, err := os.ReadFile(headerPath)
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	var header BackupHeader
	if err := json.Unmarshal(headerData, &header); err != nil {
		return nil, fmt.Errorf("parse header: %w", err)
	}

	if header.Magic != BackupMagic {
		log.Error("[RESTORE] Invalid backup file: bad magic number")
		return nil, ErrInvalidBackup
	}
	if header.Version != BackupVersion {
		log.Error("[RESTORE] Version mismatch: expected %d, got %d", BackupVersion, header.Version)
		return nil, ErrVersionMismatch
	}

	log.Debug("[RESTORE] Header validated: %d entries, %s, created %v",
		header.EntryCount, formatBytes(header.DataSize), header.CreatedAt)

	m.updateProgress(&BackupProgress{
		Operation:    "restore",
		InProgress:   true,
		StartTime:    stats.StartTime,
		EntriesTotal: header.EntryCount,
	})

	// Open data file
	file, err := os.Open(opts.InputPath)
	if err != nil {
		return nil, fmt.Errorf("open backup file: %w", err)
	}
	defer file.Close()

	// Setup reader chain
	var reader io.Reader = file

	if header.Compression == CompressionGzip {
		gzReader, err := gzip.NewReader(file)
		if err != nil {
			return nil, fmt.Errorf("create gzip reader: %w", err)
		}
		defer gzReader.Close()
		reader = gzReader
		stats.Compression = "gzip"
	} else {
		stats.Compression = "none"
	}

	bufReader := bufio.NewReaderSize(reader, 64*1024)
	hashReader := &hashingReader{r: bufReader, h: sha256.New()}

	// Read and restore entries
	var entriesDone int64
	var bytesRead int64

	for {
		// Read entry length
		lenBuf := make([]byte, 4)
		_, err := io.ReadFull(hashReader, lenBuf)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read entry length: %w", err)
		}

		entryLen := binary.BigEndian.Uint32(lenBuf)
		data := make([]byte, entryLen)
		if _, err := io.ReadFull(hashReader, data); err != nil {
			return nil, fmt.Errorf("read entry data: %w", err)
		}

		bytesRead += int64(4 + len(data))

		var entry BackupEntry
		if err := json.Unmarshal(data, &entry); err != nil {
			return nil, fmt.Errorf("unmarshal entry: %w", err)
		}

		// Skip expired entries
		if entry.TTL > 0 && time.Now().UnixNano() > entry.Timestamp+entry.TTL {
			stats.EntriesSkipped++
			continue
		}

		if !opts.DryRun {
			if err := sink.PutWithTimestamp(entry.Key, entry.Value, entry.Timestamp); err != nil {
				return nil, fmt.Errorf("restore entry: %w", err)
			}
		}

		stats.EntriesAdded++
		entriesDone++

		// Update progress
		if entriesDone%1000 == 0 {
			m.updateProgress(&BackupProgress{
				Operation:    "restore",
				InProgress:   true,
				StartTime:    stats.StartTime,
				EntriesTotal: header.EntryCount,
				EntriesDone:  entriesDone,
				BytesDone:    bytesRead,
				Percentage:   float64(entriesDone) / float64(header.EntryCount) * 100,
			})
		}

		// Log progress every 10000 entries
		if entriesDone%10000 == 0 {
			pct := float64(entriesDone) / float64(header.EntryCount) * 100
			log.Debug("[RESTORE] Progress: %d/%d entries (%.1f%%)", entriesDone, header.EntryCount, pct)
		}
	}

	// Verify checksum
	actualChecksum := fmt.Sprintf("%x", hashReader.h.Sum(nil))
	if actualChecksum != header.Checksum {
		log.Error("[RESTORE] Checksum mismatch: expected %s, got %s", header.Checksum, actualChecksum)
		return nil, fmt.Errorf("%w: expected %s, got %s", ErrChecksumMismatch, header.Checksum, actualChecksum)
	}
	log.Debug("[RESTORE] Checksum verified: %s", actualChecksum)

	stats.EntryCount = entriesDone + stats.EntriesSkipped
	stats.BytesRead = bytesRead
	stats.EndTime = time.Now()
	stats.Duration = stats.EndTime.Sub(stats.StartTime)

	log.Info("[RESTORE] Completed: %d added, %d skipped, took %v", stats.EntriesAdded, stats.EntriesSkipped, stats.Duration)
	return stats, nil
}

// ListBackups returns available backups in a directory.
func (m *Manager) ListBackups(dir string) ([]BackupInfo, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.meta"))
	if err != nil {
		return nil, err
	}

	var backups []BackupInfo
	for _, metaFile := range files {
		data, err := os.ReadFile(metaFile)
		if err != nil {
			continue
		}

		var header BackupHeader
		if err := json.Unmarshal(data, &header); err != nil {
			continue
		}

		dataFile := metaFile[:len(metaFile)-5] // Remove .meta
		stat, err := os.Stat(dataFile)
		if err != nil {
			continue
		}

		backups = append(backups, BackupInfo{
			Path:       dataFile,
			CreatedAt:  header.CreatedAt,
			NodeID:     header.NodeID,
			EntryCount: header.EntryCount,
			DataSize:   header.DataSize,
			FileSize:   stat.Size(),
			Checksum:   header.Checksum,
		})
	}

	// Sort by creation time (newest first)
	sort.Slice(backups, func(i, j int) bool {
		return backups[i].CreatedAt.After(backups[j].CreatedAt)
	})

	return backups, nil
}

// BackupInfo describes an available backup.
type BackupInfo struct {
	Path       string    `json:"path"`
	CreatedAt  time.Time `json:"created_at"`
	NodeID     string    `json:"node_id"`
	EntryCount int64     `json:"entry_count"`
	DataSize   int64     `json:"data_size"`
	FileSize   int64     `json:"file_size"`
	Checksum   string    `json:"checksum"`
}

// ValidateBackup validates a backup file without restoring.
func (m *Manager) ValidateBackup(path string) (*ValidationResult, error) {
	result := &ValidationResult{
		Path:  path,
		Valid: false,
	}

	// Read header
	headerPath := path + ".meta"
	headerData, err := os.ReadFile(headerPath)
	if err != nil {
		result.Error = fmt.Sprintf("read header: %v", err)
		return result, nil
	}

	var header BackupHeader
	if err := json.Unmarshal(headerData, &header); err != nil {
		result.Error = fmt.Sprintf("parse header: %v", err)
		return result, nil
	}

	result.Header = &header

	if header.Magic != BackupMagic {
		result.Error = "invalid magic number"
		return result, nil
	}
	if header.Version != BackupVersion {
		result.Error = fmt.Sprintf("version mismatch: expected %d, got %d", BackupVersion, header.Version)
		return result, nil
	}

	// Verify data file exists
	stat, err := os.Stat(path)
	if err != nil {
		result.Error = fmt.Sprintf("data file: %v", err)
		return result, nil
	}
	result.FileSize = stat.Size()

	// Verify checksum
	file, err := os.Open(path)
	if err != nil {
		result.Error = fmt.Sprintf("open data file: %v", err)
		return result, nil
	}
	defer file.Close()

	var reader io.Reader = file
	if header.Compression == CompressionGzip {
		gzReader, err := gzip.NewReader(file)
		if err != nil {
			result.Error = fmt.Sprintf("gzip reader: %v", err)
			return result, nil
		}
		defer gzReader.Close()
		reader = gzReader
	}

	hasher := sha256.New()
	var entryCount int64

	bufReader := bufio.NewReader(reader)
	for {
		lenBuf := make([]byte, 4)
		_, err := io.ReadFull(bufReader, lenBuf)
		if err == io.EOF {
			break
		}
		if err != nil {
			result.Error = fmt.Sprintf("read entry length: %v", err)
			return result, nil
		}

		hasher.Write(lenBuf)

		entryLen := binary.BigEndian.Uint32(lenBuf)
		data := make([]byte, entryLen)
		if _, err := io.ReadFull(bufReader, data); err != nil {
			result.Error = fmt.Sprintf("read entry data: %v", err)
			return result, nil
		}

		hasher.Write(data)
		entryCount++
	}

	actualChecksum := fmt.Sprintf("%x", hasher.Sum(nil))
	result.ActualChecksum = actualChecksum
	result.EntryCount = entryCount

	if actualChecksum != header.Checksum {
		result.Error = fmt.Sprintf("checksum mismatch: expected %s, got %s", header.Checksum, actualChecksum)
		return result, nil
	}

	if entryCount != header.EntryCount {
		result.Error = fmt.Sprintf("entry count mismatch: expected %d, got %d", header.EntryCount, entryCount)
		return result, nil
	}

	result.Valid = true
	return result, nil
}

// ValidationResult holds backup validation results.
type ValidationResult struct {
	Path           string        `json:"path"`
	Valid          bool          `json:"valid"`
	Error          string        `json:"error,omitempty"`
	Header         *BackupHeader `json:"header,omitempty"`
	FileSize       int64         `json:"file_size"`
	EntryCount     int64         `json:"entry_count"`
	ActualChecksum string        `json:"actual_checksum,omitempty"`
}

func (m *Manager) updateProgress(p *BackupProgress) {
	m.progress.Store(p)
}

func isExpired(e *Entry) bool {
	if e.TTL == 0 {
		return false
	}
	return time.Now().UnixNano() > e.Timestamp+e.TTL
}

func formatBytes(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// hashingReader wraps a reader and computes hash of all data read.
type hashingReader struct {
	r io.Reader
	h hash.Hash
}

func (hr *hashingReader) Read(p []byte) (n int, err error) {
	n, err = hr.r.Read(p)
	if n > 0 {
		hr.h.Write(p[:n])
	}
	return
}
