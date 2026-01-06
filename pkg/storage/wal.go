// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// WAL constants
const (
	walEntryPut = 0x01
	walEntryDel = 0x02
)

// WAL fragmentation constants
const (
	WALBlockSize  = 32768 // 32KB blocks
	WALHeaderSize = 7     // CRC(4) + Length(2) + Type(1)
)

var (
	ErrWALCorrupt     = errors.New("WAL file is corrupt")
	ErrWALCorrupted   = errors.New("WAL file corrupted")
	ErrMemtableFrozen = errors.New("memtable is frozen")
)

// WALSyncMode determines how WAL syncs to disk.
type WALSyncMode int

const (
	WALSyncNone     WALSyncMode = 0 // No sync, fastest, risk of data loss
	WALSyncPeriodic WALSyncMode = 1 // Sync periodically
	WALSyncAlways   WALSyncMode = 2 // Sync on every write, slowest
)

// RecordType represents the type of WAL record fragment.
type RecordType byte

const (
	RecordZero   RecordType = 0 // Padding/reserved
	RecordFull   RecordType = 1 // Complete record in one fragment
	RecordFirst  RecordType = 2 // First fragment of multi-part record
	RecordMiddle RecordType = 3 // Middle fragment
	RecordLast   RecordType = 4 // Last fragment
)

// WALEntry represents a single WAL entry.
type WALEntry struct {
	Type      byte
	Key       []byte
	Value     []byte
	Timestamp int64
	TTL       int64
}

// =============================================================================
// WAL WRITER
// =============================================================================

// WALWriter writes records to write-ahead log with fragmentation support.
// Large records are automatically split across multiple 32KB blocks.
type WALWriter struct {
	file        *os.File
	blockOffset int // Current position within 32KB block
	mu          sync.Mutex
	syncMode    WALSyncMode
	path        string
}

// NewWALWriter creates a new WAL writer.
func NewWALWriter(filename string, syncMode WALSyncMode) (*WALWriter, error) {
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}

	// Get current file size to determine block offset
	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	return &WALWriter{
		file:        file,
		blockOffset: int(stat.Size() % WALBlockSize),
		syncMode:    syncMode,
		path:        filename,
	}, nil
}

// AddRecord writes a record to the WAL, fragmenting if necessary.
// Record may be split across multiple blocks if it doesn't fit in one.
func (w *WALWriter) AddRecord(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	left := len(data)
	offset := 0
	isFirst := true

	for left > 0 {
		leftInBlock := WALBlockSize - w.blockOffset

		// If not enough space for header, pad and start new block
		if leftInBlock < WALHeaderSize {
			if leftInBlock > 0 {
				padding := make([]byte, leftInBlock)
				if _, err := w.file.Write(padding); err != nil {
					return err
				}
			}
			w.blockOffset = 0
			leftInBlock = WALBlockSize
		}

		// Calculate fragment size
		avail := leftInBlock - WALHeaderSize
		fragmentLen := left
		if fragmentLen > avail {
			fragmentLen = avail
		}

		// Determine record type
		var recordType RecordType
		isLast := (left == fragmentLen)
		if isFirst && isLast {
			recordType = RecordFull
		} else if isFirst {
			recordType = RecordFirst
		} else if isLast {
			recordType = RecordLast
		} else {
			recordType = RecordMiddle
		}

		// Write fragment
		fragment := data[offset : offset+fragmentLen]
		if err := w.writePhysicalRecord(recordType, fragment); err != nil {
			return err
		}

		left -= fragmentLen
		offset += fragmentLen
		isFirst = false
	}

	// Sync based on mode
	if w.syncMode == WALSyncAlways {
		return w.file.Sync()
	}

	return nil
}

// writePhysicalRecord writes a single physical record with header.
// Header format: CRC(4) + Length(2) + Type(1)
func (w *WALWriter) writePhysicalRecord(rtype RecordType, data []byte) error {
	// Build header
	header := make([]byte, WALHeaderSize)

	// CRC is calculated over type + data
	crcData := append([]byte{byte(rtype)}, data...)
	crc := crc32.ChecksumIEEE(crcData)
	binary.LittleEndian.PutUint32(header[0:4], crc)

	// Length (2 bytes, little endian)
	binary.LittleEndian.PutUint16(header[4:6], uint16(len(data)))

	// Type (1 byte)
	header[6] = byte(rtype)

	// Write header + data
	if _, err := w.file.Write(header); err != nil {
		return err
	}
	if _, err := w.file.Write(data); err != nil {
		return err
	}

	w.blockOffset += WALHeaderSize + len(data)
	return nil
}

// Sync flushes data to disk.
func (w *WALWriter) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Sync()
}

// Truncate clears the WAL file.
func (w *WALWriter) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}
	w.blockOffset = 0
	return nil
}

// Close closes the WAL file.
func (w *WALWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

// Path returns the WAL file path.
func (w *WALWriter) Path() string {
	return w.path
}

// Size returns the current file size.
func (w *WALWriter) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	stat, _ := w.file.Stat()
	if stat == nil {
		return 0
	}
	return stat.Size()
}

// =============================================================================
// WAL READER
// =============================================================================

// WALReader reads records from a WAL file.
type WALReader struct {
	file        *os.File
	blockOffset int
	endOfFile   bool
	path        string
}

// NewWALReader creates a new WAL reader.
func NewWALReader(filename string) (*WALReader, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}

	return &WALReader{
		file: file,
		path: filename,
	}, nil
}

// ReadRecord reads the next complete record from the WAL.
// Handles reassembly of fragmented records.
// Returns io.EOF when no more records.
func (r *WALReader) ReadRecord() ([]byte, error) {
	if r.endOfFile {
		return nil, io.EOF
	}

	var result []byte
	inFragmentedRecord := false

	for {
		rtype, data, err := r.readPhysicalRecord()
		if err != nil {
			if err == io.EOF && len(result) > 0 {
				// Partial record at EOF
				return nil, io.ErrUnexpectedEOF
			}
			r.endOfFile = true
			return nil, err
		}

		switch rtype {
		case RecordZero:
			// Skip padding, continue to next record
			continue

		case RecordFull:
			if inFragmentedRecord {
				// Unexpected full record in middle of fragmented record
				return nil, ErrWALCorrupted
			}
			return data, nil

		case RecordFirst:
			if inFragmentedRecord {
				// Unexpected first record in middle of fragmented record
				return nil, ErrWALCorrupted
			}
			result = append(result, data...)
			inFragmentedRecord = true

		case RecordMiddle:
			if !inFragmentedRecord {
				return nil, ErrWALCorrupted
			}
			result = append(result, data...)

		case RecordLast:
			if !inFragmentedRecord {
				return nil, ErrWALCorrupted
			}
			result = append(result, data...)
			return result, nil

		default:
			return nil, ErrWALCorrupted
		}
	}
}

// readPhysicalRecord reads a single physical record.
func (r *WALReader) readPhysicalRecord() (RecordType, []byte, error) {
	// Check if we need to skip to next block
	leftInBlock := WALBlockSize - r.blockOffset
	if leftInBlock < WALHeaderSize {
		// Skip remaining bytes in block
		if leftInBlock > 0 {
			skip := make([]byte, leftInBlock)
			if _, err := io.ReadFull(r.file, skip); err != nil {
				return RecordZero, nil, err
			}
		}
		r.blockOffset = 0
	}

	// Read header
	header := make([]byte, WALHeaderSize)
	n, err := io.ReadFull(r.file, header)
	if err != nil {
		return RecordZero, nil, err
	}
	if n < WALHeaderSize {
		return RecordZero, nil, io.ErrUnexpectedEOF
	}
	r.blockOffset += WALHeaderSize

	// Parse header
	crc := binary.LittleEndian.Uint32(header[0:4])
	length := binary.LittleEndian.Uint16(header[4:6])
	recordType := RecordType(header[6])

	// Check for zero record (padding)
	if recordType == RecordZero && length == 0 {
		return RecordZero, nil, nil
	}

	// Read data
	data := make([]byte, length)
	n, err = io.ReadFull(r.file, data)
	if err != nil {
		return RecordZero, nil, err
	}
	if n < int(length) {
		return RecordZero, nil, io.ErrUnexpectedEOF
	}
	r.blockOffset += int(length)

	// Verify CRC
	crcData := append([]byte{byte(recordType)}, data...)
	if crc32.ChecksumIEEE(crcData) != crc {
		return RecordZero, nil, ErrWALCorrupted
	}

	return recordType, data, nil
}

// ReadAll reads all records from the WAL.
func (r *WALReader) ReadAll() ([][]byte, error) {
	var records [][]byte
	for {
		record, err := r.ReadRecord()
		if err == io.EOF {
			break
		}
		if err != nil {
			return records, err // Return what we have so far
		}
		records = append(records, record)
	}
	return records, nil
}

// Close closes the WAL reader.
func (r *WALReader) Close() error {
	return r.file.Close()
}

// Reset seeks back to the beginning of the file.
func (r *WALReader) Reset() error {
	if _, err := r.file.Seek(0, 0); err != nil {
		return err
	}
	r.blockOffset = 0
	r.endOfFile = false
	return nil
}

// =============================================================================
// WAL ENTRY ENCODER/DECODER
// =============================================================================

// EncodeWALEntry encodes a WAL entry for the WAL.
// Format: type(1) + keyLen(4) + key + valueLen(4) + value + timestamp(8) + ttl(8)
func EncodeWALEntry(entry *WALEntry) []byte {
	size := 1 + 4 + len(entry.Key) + 4 + len(entry.Value) + 8 + 8
	buf := make([]byte, size)

	offset := 0
	buf[offset] = entry.Type
	offset++

	binary.BigEndian.PutUint32(buf[offset:], uint32(len(entry.Key)))
	offset += 4
	copy(buf[offset:], entry.Key)
	offset += len(entry.Key)

	binary.BigEndian.PutUint32(buf[offset:], uint32(len(entry.Value)))
	offset += 4
	copy(buf[offset:], entry.Value)
	offset += len(entry.Value)

	binary.BigEndian.PutUint64(buf[offset:], uint64(entry.Timestamp))
	offset += 8

	binary.BigEndian.PutUint64(buf[offset:], uint64(entry.TTL))

	return buf
}

// DecodeWALEntry decodes a WAL entry from WAL data.
func DecodeWALEntry(data []byte) (*WALEntry, error) {
	if len(data) < 25 { // Minimum: type(1) + keyLen(4) + valueLen(4) + ts(8) + ttl(8)
		return nil, errors.New("WAL entry too short")
	}

	offset := 0

	entryType := data[offset]
	offset++

	keyLen := binary.BigEndian.Uint32(data[offset:])
	offset += 4

	if offset+int(keyLen)+4 > len(data) {
		return nil, errors.New("WAL entry key truncated")
	}

	key := make([]byte, keyLen)
	copy(key, data[offset:offset+int(keyLen)])
	offset += int(keyLen)

	valueLen := binary.BigEndian.Uint32(data[offset:])
	offset += 4

	if offset+int(valueLen)+16 > len(data) {
		return nil, errors.New("WAL entry value truncated")
	}

	value := make([]byte, valueLen)
	copy(value, data[offset:offset+int(valueLen)])
	offset += int(valueLen)

	timestamp := int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8

	ttl := int64(binary.BigEndian.Uint64(data[offset:]))

	return &WALEntry{
		Type:      entryType,
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
		TTL:       ttl,
	}, nil
}

// =============================================================================
// WAL MANAGER
// =============================================================================

// WALManager manages WAL files.
type WALManager struct {
	dir      string
	current  *WALWriter
	syncMode WALSyncMode
	nextID   uint64
	mu       sync.Mutex
}

// NewWALManager creates a new WAL manager.
func NewWALManager(dir string, syncMode WALSyncMode) (*WALManager, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	mgr := &WALManager{
		dir:      dir,
		syncMode: syncMode,
	}

	// Create initial WAL
	wal, err := NewWALWriter(mgr.walPath(0), syncMode)
	if err != nil {
		return nil, err
	}
	mgr.current = wal
	mgr.nextID = 1

	return mgr, nil
}

func (m *WALManager) walPath(id uint64) string {
	return m.dir + "/" + walFilename(id)
}

func walFilename(id uint64) string {
	return formatWALFilename(id)
}

func formatWALFilename(id uint64) string {
	// Format: 000001.wal
	return formatUint64(id) + ".wal"
}

func formatUint64(n uint64) string {
	s := make([]byte, 6)
	for i := 5; i >= 0; i-- {
		s[i] = byte('0' + n%10)
		n /= 10
	}
	return string(s)
}

// Append appends an entry to the current WAL.
func (m *WALManager) Append(entry *WALEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	data := EncodeWALEntry(entry)
	return m.current.AddRecord(data)
}

// Rotate creates a new WAL file.
func (m *WALManager) Rotate() (*WALWriter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	old := m.current

	wal, err := NewWALWriter(m.walPath(m.nextID), m.syncMode)
	if err != nil {
		return nil, err
	}

	m.current = wal
	m.nextID++

	return old, nil
}

// Current returns the current WAL writer.
func (m *WALManager) Current() *WALWriter {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// Sync syncs the current WAL.
func (m *WALManager) Sync() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current.Sync()
}

// Close closes the WAL manager.
func (m *WALManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current.Close()
}

// Recover reads all entries from existing WAL files.
// Returns recovered entries and any error encountered.
// Partial recovery is attempted even if some files are corrupted.
func (m *WALManager) Recover() ([]*WALEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	files, err := os.ReadDir(m.dir)
	if err != nil {
		return nil, err
	}

	var allEntries []*WALEntry
	var recoveryErrors []string
	corruptedFiles := 0
	corruptedEntries := 0

	for _, file := range files {
		if file.IsDir() {
			continue
		}

		path := m.dir + "/" + file.Name()
		reader, err := NewWALReader(path)
		if err != nil {
			corruptedFiles++
			recoveryErrors = append(recoveryErrors, fmt.Sprintf("failed to open WAL %s: %v", file.Name(), err))
			continue
		}

		records, err := reader.ReadAll()
		if err != nil {
			recoveryErrors = append(recoveryErrors, fmt.Sprintf("failed to read WAL %s: %v", file.Name(), err))
		}
		reader.Close()

		for _, record := range records {
			entry, err := DecodeWALEntry(record)
			if err != nil {
				corruptedEntries++
				continue
			}
			allEntries = append(allEntries, entry)
		}
	}

	// Log recovery summary
	if len(recoveryErrors) > 0 {
		fmt.Fprintf(os.Stderr, "[WAL] Recovery completed with errors:\n")
		for _, e := range recoveryErrors {
			fmt.Fprintf(os.Stderr, "[WAL]   - %s\n", e)
		}
		fmt.Fprintf(os.Stderr, "[WAL] Recovered %d entries, %d corrupted files, %d corrupted entries\n",
			len(allEntries), corruptedFiles, corruptedEntries)
	}

	// Return error if any files were completely unreadable
	if corruptedFiles > 0 {
		return allEntries, fmt.Errorf("WAL recovery: %d files corrupted, %d entries unreadable", corruptedFiles, corruptedEntries)
	}

	return allEntries, nil
}
