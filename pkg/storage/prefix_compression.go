// Package storage implements an LSM-tree based storage engine.
package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// Constants for prefix compression
const (
	RestartInterval     = 16   // Restart point every 16 keys
	MaxSharedBytes      = 1024 // Maximum shared prefix length
)

// PrefixBlockBuilder builds a data block with prefix compression.
// Keys share prefixes with previous keys, reducing storage size.
// Every RestartInterval keys, a restart point is created where the full key is stored.
type PrefixBlockBuilder struct {
	buffer       bytes.Buffer
	restarts     []uint32 // Offsets of restart points
	counter      int      // Entries since last restart
	lastKey      []byte   // Last key written (for prefix calculation)
	entryCount   int      // Total entries in block
	finished     bool
	varintBuf    [binary.MaxVarintLen64]byte // Reusable buffer for varint encoding
}

// NewPrefixBlockBuilder creates a new prefix-compressed block builder.
func NewPrefixBlockBuilder() *PrefixBlockBuilder {
	return &PrefixBlockBuilder{
		restarts: []uint32{0}, // First entry is always a restart point
	}
}

// Add adds an entry to the block with prefix compression.
// Returns the number of bytes written.
func (bb *PrefixBlockBuilder) Add(entry *Entry) int {
	if bb.finished {
		return 0
	}

	startLen := bb.buffer.Len()

	// Encode the entry
	key := entry.Key
	var shared int

	if bb.counter < RestartInterval && len(bb.lastKey) > 0 {
		// Calculate shared prefix with last key
		shared = bb.sharedPrefix(bb.lastKey, key)
		if shared > MaxSharedBytes {
			shared = MaxSharedBytes
		}
	} else {
		// Restart point: store full key
		if bb.counter >= RestartInterval {
			bb.restarts = append(bb.restarts, uint32(bb.buffer.Len()))
			bb.counter = 0
		}
		shared = 0
	}

	nonShared := len(key) - shared

	// Encode value with metadata
	valueData := bb.encodeValue(entry)

	// Write: shared_len(varint) | non_shared_len(varint) | value_len(varint) | key_delta | value
	bb.writeVarint(uint64(shared))
	bb.writeVarint(uint64(nonShared))
	bb.writeVarint(uint64(len(valueData)))
	bb.buffer.Write(key[shared:]) // Key delta (non-shared portion)
	bb.buffer.Write(valueData)

	bb.lastKey = append(bb.lastKey[:0], key...)
	bb.counter++
	bb.entryCount++

	return bb.buffer.Len() - startLen
}

// encodeValue encodes an entry's value with metadata.
// Format: value + timestamp(8) + flags(1) + [ttl(8)]
func (bb *PrefixBlockBuilder) encodeValue(entry *Entry) []byte {
	flags := byte(0)
	if entry.Tombstone {
		flags |= 0x01
	}
	if entry.TTL > 0 {
		flags |= 0x02
	}

	size := len(entry.Value) + 9 // value + timestamp + flags
	if entry.TTL > 0 {
		size += 8 // add space for TTL
	}

	buf := make([]byte, size)
	offset := copy(buf, entry.Value)

	binary.BigEndian.PutUint64(buf[offset:], uint64(entry.Timestamp))
	offset += 8

	// Write TTL before flags if present, so flags is always at the end
	if entry.TTL > 0 {
		binary.BigEndian.PutUint64(buf[offset:], uint64(entry.TTL))
		offset += 8
	}

	buf[offset] = flags

	return buf
}

// sharedPrefix calculates the length of shared prefix between two keys.
func (bb *PrefixBlockBuilder) sharedPrefix(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// writeVarint writes a variable-length integer to the buffer.
func (bb *PrefixBlockBuilder) writeVarint(v uint64) {
	n := binary.PutUvarint(bb.varintBuf[:], v)
	bb.buffer.Write(bb.varintBuf[:n])
}

// CurrentSize returns the current block size including restart array.
func (bb *PrefixBlockBuilder) CurrentSize() int {
	// Data + restart array + restart count
	return bb.buffer.Len() + len(bb.restarts)*4 + 4
}

// EstimatedSize returns estimated final size (same as CurrentSize for now).
func (bb *PrefixBlockBuilder) EstimatedSize() int {
	return bb.CurrentSize()
}

// EntryCount returns the number of entries in the block.
func (bb *PrefixBlockBuilder) EntryCount() int {
	return bb.entryCount
}

// Empty returns true if the block has no entries.
func (bb *PrefixBlockBuilder) Empty() bool {
	return bb.entryCount == 0
}

// Finish completes the block and returns the serialized data.
// Format: [entries...][restart_point_0(4)]...[restart_point_n(4)][num_restarts(4)]
func (bb *PrefixBlockBuilder) Finish() []byte {
	if bb.finished {
		return bb.buffer.Bytes()
	}
	bb.finished = true

	// Append restart points
	for _, restart := range bb.restarts {
		buf := make([]byte, 4)
		binary.LittleEndian.PutUint32(buf, restart)
		bb.buffer.Write(buf)
	}

	// Append number of restarts
	buf := make([]byte, 4)
	binary.LittleEndian.PutUint32(buf, uint32(len(bb.restarts)))
	bb.buffer.Write(buf)

	return bb.buffer.Bytes()
}

// Reset clears the block builder for reuse.
func (bb *PrefixBlockBuilder) Reset() {
	bb.buffer.Reset()
	bb.restarts = []uint32{0}
	bb.counter = 0
	bb.lastKey = nil
	bb.entryCount = 0
	bb.finished = false
}

// LastKey returns a copy of the last key added.
func (bb *PrefixBlockBuilder) LastKey() []byte {
	if len(bb.lastKey) == 0 {
		return nil
	}
	return append([]byte{}, bb.lastKey...)
}

// =============================================================================
// PREFIX BLOCK READER
// =============================================================================

// PrefixBlockReader reads entries from a prefix-compressed block.
type PrefixBlockReader struct {
	data       []byte
	restarts   []uint32
	dataEnd    int // End of data region (before restarts)
}

// NewPrefixBlockReader creates a reader for a prefix-compressed block.
func NewPrefixBlockReader(data []byte) (*PrefixBlockReader, error) {
	if len(data) < 4 {
		return nil, errors.New("block too small")
	}

	// Read number of restarts from end
	numRestarts := binary.LittleEndian.Uint32(data[len(data)-4:])
	
	// Calculate where restarts array begins
	restartsStart := len(data) - 4 - int(numRestarts)*4
	if restartsStart < 0 {
		return nil, errors.New("invalid restart array")
	}

	// Read restart points
	restarts := make([]uint32, numRestarts)
	for i := uint32(0); i < numRestarts; i++ {
		offset := restartsStart + int(i)*4
		restarts[i] = binary.LittleEndian.Uint32(data[offset:])
	}

	return &PrefixBlockReader{
		data:     data,
		restarts: restarts,
		dataEnd:  restartsStart,
	}, nil
}

// Get searches for a key in the block.
// Returns the entry if found, or nil if not found.
func (br *PrefixBlockReader) Get(key []byte) (*Entry, error) {
	// Binary search on restart points to find starting position
	restartIdx := br.searchRestarts(key)
	
	var startOffset int
	if restartIdx > 0 {
		startOffset = int(br.restarts[restartIdx-1])
	}

	// Linear scan from restart point
	return br.scanFromOffset(startOffset, key)
}

// searchRestarts finds the restart point to start searching from.
func (br *PrefixBlockReader) searchRestarts(key []byte) int {
	left, right := 0, len(br.restarts)
	
	for left < right {
		mid := (left + right) / 2
		
		// Decode key at restart point
		restartKey, _, err := br.decodeKeyAt(int(br.restarts[mid]))
		if err != nil {
			right = mid
			continue
		}
		
		cmp := bytes.Compare(restartKey, key)
		if cmp < 0 {
			left = mid + 1
		} else {
			right = mid
		}
	}
	
	return left
}

// decodeKeyAt decodes the key at a given offset.
// At restart points, shared=0, so we get the full key.
func (br *PrefixBlockReader) decodeKeyAt(offset int) ([]byte, int, error) {
	if offset >= br.dataEnd {
		return nil, 0, errors.New("offset out of range")
	}

	pos := offset

	shared, n := binary.Uvarint(br.data[pos:])
	if n <= 0 {
		return nil, 0, errors.New("failed to decode shared length")
	}
	pos += n

	nonShared, n := binary.Uvarint(br.data[pos:])
	if n <= 0 {
		return nil, 0, errors.New("failed to decode non-shared length")
	}
	pos += n

	valueLen, n := binary.Uvarint(br.data[pos:])
	if n <= 0 {
		return nil, 0, errors.New("failed to decode value length")
	}
	pos += n

	if pos+int(nonShared) > br.dataEnd {
		return nil, 0, errors.New("key extends beyond block")
	}

	// At restart points, shared should be 0
	key := make([]byte, shared+nonShared)
	copy(key[shared:], br.data[pos:pos+int(nonShared)])

	nextPos := pos + int(nonShared) + int(valueLen)
	return key, nextPos, nil
}

// scanFromOffset scans entries starting from offset looking for key.
func (br *PrefixBlockReader) scanFromOffset(startOffset int, searchKey []byte) (*Entry, error) {
	pos := startOffset
	var currentKey []byte

	for pos < br.dataEnd {
		// Decode shared length
		shared, n := binary.Uvarint(br.data[pos:])
		if n <= 0 {
			break
		}
		pos += n

		// Decode non-shared length
		nonShared, n := binary.Uvarint(br.data[pos:])
		if n <= 0 {
			break
		}
		pos += n

		// Decode value length
		valueLen, n := binary.Uvarint(br.data[pos:])
		if n <= 0 {
			break
		}
		pos += n

		if pos+int(nonShared)+int(valueLen) > br.dataEnd {
			return nil, errors.New("entry extends beyond block")
		}

		// Reconstruct key using prefix compression
		keyDelta := br.data[pos : pos+int(nonShared)]
		pos += int(nonShared)

		if shared == 0 {
			currentKey = make([]byte, nonShared)
			copy(currentKey, keyDelta)
		} else {
			if int(shared) > len(currentKey) {
				return nil, errors.New("shared length exceeds previous key")
			}
			newKey := make([]byte, int(shared)+int(nonShared))
			copy(newKey, currentKey[:shared])
			copy(newKey[shared:], keyDelta)
			currentKey = newKey
		}

		// Decode value
		valueData := br.data[pos : pos+int(valueLen)]
		pos += int(valueLen)

		// Compare keys
		cmp := bytes.Compare(currentKey, searchKey)
		if cmp == 0 {
			return br.decodeValueData(currentKey, valueData)
		}
		if cmp > 0 {
			// Passed the key, not found
			return nil, nil
		}
	}

	return nil, nil
}

// decodeValueData decodes the value portion of an entry.
func (br *PrefixBlockReader) decodeValueData(key, data []byte) (*Entry, error) {
	if len(data) < 9 {
		return nil, errors.New("value data too short")
	}

	// Format: [value][timestamp:8][ttl:8 if TTL flag is set][flags:1]
	// Flags is always at the last byte

	// Read flags from the end
	flags := data[len(data)-1]
	metaSize := 9 // timestamp(8) + flags(1)

	// If TTL flag is set, add TTL size
	if flags&0x02 != 0 {
		if len(data) < 17 {
			return nil, errors.New("value data too short for TTL")
		}
		metaSize += 8 // timestamp(8) + ttl(8) + flags(1)
	}

	metaStart := len(data) - metaSize

	entry := &Entry{
		Key:   append([]byte{}, key...),
		Value: append([]byte{}, data[:metaStart]...),
	}

	offset := metaStart
	entry.Timestamp = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8

	if flags&0x02 != 0 {
		entry.TTL = int64(binary.BigEndian.Uint64(data[offset:]))
		offset += 8
	}

	entry.Tombstone = flags&0x01 != 0

	return entry, nil
}

// NewIterator creates an iterator over the block.
func (br *PrefixBlockReader) NewIterator() *PrefixBlockIterator {
	return &PrefixBlockIterator{
		reader:  br,
		pos:     0,
		lastKey: nil,
	}
}

// =============================================================================
// PREFIX BLOCK ITERATOR
// =============================================================================

// PrefixBlockIterator iterates over entries in a prefix-compressed block.
type PrefixBlockIterator struct {
	reader  *PrefixBlockReader
	pos     int
	lastKey []byte
	current *Entry
	err     error
}

// Next advances to the next entry.
func (it *PrefixBlockIterator) Next() bool {
	if it.pos >= it.reader.dataEnd {
		return false
	}

	// Decode shared length
	shared, n := binary.Uvarint(it.reader.data[it.pos:])
	if n <= 0 {
		return false
	}
	it.pos += n

	// Decode non-shared length
	nonShared, n := binary.Uvarint(it.reader.data[it.pos:])
	if n <= 0 {
		return false
	}
	it.pos += n

	// Decode value length
	valueLen, n := binary.Uvarint(it.reader.data[it.pos:])
	if n <= 0 {
		return false
	}
	it.pos += n

	if it.pos+int(nonShared)+int(valueLen) > it.reader.dataEnd {
		it.err = errors.New("entry extends beyond block")
		return false
	}

	// Reconstruct key
	keyDelta := it.reader.data[it.pos : it.pos+int(nonShared)]
	it.pos += int(nonShared)

	var key []byte
	if shared == 0 {
		key = make([]byte, nonShared)
		copy(key, keyDelta)
	} else {
		if int(shared) > len(it.lastKey) {
			it.err = errors.New("shared length exceeds previous key")
			return false
		}
		key = make([]byte, int(shared)+int(nonShared))
		copy(key, it.lastKey[:shared])
		copy(key[shared:], keyDelta)
	}
	it.lastKey = key

	// Decode value
	valueData := it.reader.data[it.pos : it.pos+int(valueLen)]
	it.pos += int(valueLen)

	entry, err := it.reader.decodeValueData(key, valueData)
	if err != nil {
		it.err = err
		return false
	}

	it.current = entry
	return true
}

// Entry returns the current entry.
func (it *PrefixBlockIterator) Entry() *Entry {
	return it.current
}

// Error returns any error encountered.
func (it *PrefixBlockIterator) Error() error {
	return it.err
}

// SeekToFirst positions the iterator at the first entry.
func (it *PrefixBlockIterator) SeekToFirst() {
	it.pos = 0
	it.lastKey = nil
	it.current = nil
	it.err = nil
}

// =============================================================================
// BLOCK WITH CRC
// =============================================================================

// BlockWithTrailer wraps block data with compression type and CRC.
type BlockWithTrailer struct {
	Data            []byte
	CompressionType byte
	CRC             uint32
}

// EncodeBlockWithTrailer encodes a block with trailer (compression + CRC).
func EncodeBlockWithTrailer(data []byte, compressionType byte) []byte {
	crc := crc32.ChecksumIEEE(data)
	
	result := make([]byte, len(data)+5)
	copy(result, data)
	result[len(data)] = compressionType
	binary.LittleEndian.PutUint32(result[len(data)+1:], crc)
	
	return result
}

// DecodeBlockWithTrailer decodes a block and verifies CRC.
func DecodeBlockWithTrailer(data []byte) ([]byte, byte, error) {
	if len(data) < 5 {
		return nil, 0, errors.New("block too small")
	}

	blockData := data[:len(data)-5]
	compressionType := data[len(data)-5]
	expectedCRC := binary.LittleEndian.Uint32(data[len(data)-4:])

	actualCRC := crc32.ChecksumIEEE(blockData)
	if actualCRC != expectedCRC {
		return nil, 0, errors.New("block CRC mismatch")
	}

	return blockData, compressionType, nil
}

// PrefixBlockIteratorWrapper wraps PrefixBlockIterator to implement Iterator interface.
type PrefixBlockIteratorWrapper struct {
	iter *PrefixBlockIterator
}

// NewPrefixBlockIteratorWrapper creates a wrapper that implements Iterator.
func NewPrefixBlockIteratorWrapper(iter *PrefixBlockIterator) *PrefixBlockIteratorWrapper {
	return &PrefixBlockIteratorWrapper{iter: iter}
}

// Next advances to the next entry.
func (w *PrefixBlockIteratorWrapper) Next() bool {
	return w.iter.Next()
}

// Entry returns the current entry.
func (w *PrefixBlockIteratorWrapper) Entry() *Entry {
	return w.iter.Entry()
}

// Error returns any error encountered.
func (w *PrefixBlockIteratorWrapper) Error() error {
	return w.iter.Error()
}

// Close releases resources (no-op for block iterator).
func (w *PrefixBlockIteratorWrapper) Close() {
	// No resources to release
}

// Verify PrefixBlockIteratorWrapper implements Iterator interface
var _ Iterator = (*PrefixBlockIteratorWrapper)(nil)
