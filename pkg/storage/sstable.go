package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

// SSTable format constants
const (
	ssTableMagic         = 0x53535433 // "SST3" - version 3 with prefix compression
	ssTableVersion       = 3
	ssTableMagicOriginal = 0x53535442 // "SSTB" - original format
	ssTableBlockSize     = 4096
	blockTrailerSize     = 5  // compression(1) + crc(4)
	ssTableFooterSize    = 48
	metaIndexMagic       = 0x4D455441 // "META"

	// Original format constants (for backward compatibility)
	blockMagic  = 0x424C4B00 // "BLK\0"
	indexMagic  = 0x494E4458 // "INDX"
	footerMagic = 0x464F4F54 // "FOOT"
)

// SSTableWriter writes entries to an SSTable file with optional prefix compression.
type SSTableWriter struct {
	file          *os.File
	path          string
	blockSize     int
	bloom         *BloomFilter
	index         []IndexEntry
	dataOffset    int64
	blockBuilder  *PrefixBlockBuilder
	entryCount    int64
	firstKey      []byte
	lastKey       []byte
	minTS         int64
	maxTS         int64
	usePrefixComp bool
}

// IndexEntry represents a block index entry.
type IndexEntry struct {
	Key    []byte // Last key in the block (for prefix compression format) or first key (original format)
	Offset int64
	Size   int64
}

// NewSSTableWriter creates a new SSTable writer with prefix compression disabled.
// For prefix compression, use NewSSTableWriterWithCompression.
func NewSSTableWriter(path string, blockSize int, expectedEntries uint64) (*SSTableWriter, error) {
	return NewSSTableWriterWithCompression(path, blockSize, expectedEntries, false)
}

// NewSSTableWriterWithCompression creates a new SSTable writer with optional prefix compression.
func NewSSTableWriterWithCompression(path string, blockSize int, expectedEntries uint64, usePrefixCompression bool) (*SSTableWriter, error) {
	if blockSize <= 0 {
		blockSize = ssTableBlockSize
	}

	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	// Write header
	header := make([]byte, 16)
	binary.BigEndian.PutUint32(header[0:4], ssTableMagic)
	binary.BigEndian.PutUint32(header[4:8], ssTableVersion)
	binary.BigEndian.PutUint32(header[8:12], uint32(blockSize))
	flags := uint32(0)
	if usePrefixCompression {
		flags |= 0x01 // Prefix compression enabled
	}
	binary.BigEndian.PutUint32(header[12:16], flags)

	if _, err := file.Write(header); err != nil {
		file.Close()
		return nil, err
	}

	return &SSTableWriter{
		file:          file,
		path:          path,
		blockSize:     blockSize,
		bloom:         NewBloomFilter(expectedEntries, 0.01),
		index:         make([]IndexEntry, 0),
		dataOffset:    16,
		blockBuilder:  NewPrefixBlockBuilder(),
		minTS:         int64(^uint64(0) >> 1),
		maxTS:         0,
		usePrefixComp: usePrefixCompression,
	}, nil
}

// Add adds an entry to the SSTable.
func (w *SSTableWriter) Add(entry *Entry) error {
	// Add to bloom filter
	w.bloom.Add(entry.Key)

	// Track first/last keys
	if w.firstKey == nil {
		w.firstKey = append([]byte{}, entry.Key...)
	}
	w.lastKey = append(w.lastKey[:0], entry.Key...)

	// Track timestamps
	if entry.Timestamp < w.minTS {
		w.minTS = entry.Timestamp
	}
	if entry.Timestamp > w.maxTS {
		w.maxTS = entry.Timestamp
	}

	// Add to current block
	w.blockBuilder.Add(entry)
	w.entryCount++

	// Check if we should flush the block
	if w.blockBuilder.EstimatedSize() >= w.blockSize {
		return w.flushBlock()
	}

	return nil
}

// flushBlock writes the current block to disk.
func (w *SSTableWriter) flushBlock() error {
	if w.blockBuilder.Empty() {
		return nil
	}

	// Get the last key before finishing
	lastKey := w.blockBuilder.LastKey()

	// Finish the block (adds restart array)
	blockData := w.blockBuilder.Finish()

	// Add CRC and compression type
	blockWithTrailer := EncodeBlockWithTrailer(blockData, 0) // 0 = no compression

	// Record block position
	blockStart := w.dataOffset

	// Write to file
	if _, err := w.file.Write(blockWithTrailer); err != nil {
		return err
	}

	// Add index entry
	w.index = append(w.index, IndexEntry{
		Key:    append([]byte{}, lastKey...),
		Offset: blockStart,
		Size:   int64(len(blockWithTrailer)),
	})

	w.dataOffset += int64(len(blockWithTrailer))

	// Reset block builder
	w.blockBuilder.Reset()

	return nil
}

// Close finalizes and closes the SSTable.
func (w *SSTableWriter) Close() error {
	// Flush remaining data
	if err := w.flushBlock(); err != nil {
		return err
	}

	// Write bloom filter
	bloomOffset := w.dataOffset
	bloomData := w.bloom.Serialize()
	if _, err := w.file.Write(bloomData); err != nil {
		return err
	}
	w.dataOffset += int64(len(bloomData))

	// Write meta index block (contains bloom filter location)
	metaIndexOffset := w.dataOffset
	metaIndexData := w.buildMetaIndex(bloomOffset, int64(len(bloomData)))
	if _, err := w.file.Write(metaIndexData); err != nil {
		return err
	}
	w.dataOffset += int64(len(metaIndexData))

	// Write index block
	indexOffset := w.dataOffset
	indexData := w.buildIndex()
	if _, err := w.file.Write(indexData); err != nil {
		return err
	}
	w.dataOffset += int64(len(indexData))

	// Write footer
	footer := w.buildFooter(metaIndexOffset, int64(len(metaIndexData)), indexOffset, int64(len(indexData)))
	if _, err := w.file.Write(footer); err != nil {
		return err
	}

	return w.file.Close()
}

// buildMetaIndex builds the meta index block.
func (w *SSTableWriter) buildMetaIndex(bloomOffset, bloomSize int64) []byte {
	var buf bytes.Buffer

	// Magic number
	magic := make([]byte, 4)
	binary.BigEndian.PutUint32(magic, metaIndexMagic)
	buf.Write(magic)

	// Number of entries
	numEntries := make([]byte, 4)
	binary.BigEndian.PutUint32(numEntries, 1) // Just bloom filter for now
	buf.Write(numEntries)

	// Bloom filter entry
	filterName := []byte("filter.bloom")
	buf.WriteByte(byte(len(filterName)))
	buf.Write(filterName)

	// Offset and size
	offsetSize := make([]byte, 16)
	binary.BigEndian.PutUint64(offsetSize[0:8], uint64(bloomOffset))
	binary.BigEndian.PutUint64(offsetSize[8:16], uint64(bloomSize))
	buf.Write(offsetSize)

	return buf.Bytes()
}

// buildIndex builds the index block.
func (w *SSTableWriter) buildIndex() []byte {
	var buf bytes.Buffer

	// Number of entries
	numEntries := make([]byte, 4)
	binary.BigEndian.PutUint32(numEntries, uint32(len(w.index)))
	buf.Write(numEntries)

	// Index entries
	for _, entry := range w.index {
		// Key length + key + offset + size
		keyLen := make([]byte, 4)
		binary.BigEndian.PutUint32(keyLen, uint32(len(entry.Key)))
		buf.Write(keyLen)
		buf.Write(entry.Key)

		offsetSize := make([]byte, 16)
		binary.BigEndian.PutUint64(offsetSize[0:8], uint64(entry.Offset))
		binary.BigEndian.PutUint64(offsetSize[8:16], uint64(entry.Size))
		buf.Write(offsetSize)
	}

	return buf.Bytes()
}

// buildFooter builds the footer.
func (w *SSTableWriter) buildFooter(metaIndexOffset, metaIndexSize, indexOffset, indexSize int64) []byte {
	footer := make([]byte, ssTableFooterSize)

	// Meta index handle
	binary.BigEndian.PutUint64(footer[0:8], uint64(metaIndexOffset))
	binary.BigEndian.PutUint64(footer[8:16], uint64(metaIndexSize))

	// Index handle
	binary.BigEndian.PutUint64(footer[16:24], uint64(indexOffset))
	binary.BigEndian.PutUint64(footer[24:32], uint64(indexSize))

	// Entry count
	binary.BigEndian.PutUint64(footer[32:40], uint64(w.entryCount))

	// Magic number at end
	binary.BigEndian.PutUint64(footer[40:48], uint64(ssTableMagic))

	return footer
}

// =============================================================================
// SSTABLE READER
// =============================================================================

// SSTableReaderInterface defines the interface for reading SSTables.
type SSTableReaderInterface interface {
	Get(key []byte) (*Entry, error)
	Stats() SSTableStats
	Close() error
	Path() string
	FirstKey() []byte
	LastKey() []byte
	Iterator() Iterator
	MarkForDeletion()
}

// SSTableReader reads from an SSTable file.
// Supports both new format (SST3) with prefix compression and original format (SSTB).
type SSTableReader struct {
	path          string
	file          *os.File
	bloom         *BloomFilter
	index         []IndexEntry
	entryCount    int64
	blockCount    int
	minTS         int64
	maxTS         int64
	firstKey      []byte
	lastKey       []byte
	blockCache    *BlockCache
	usePrefixComp bool
	isNewFormat   bool
	mu            sync.RWMutex
	refCount      int32
	closed        bool
	pendingDel    bool
}

// OpenSSTable opens an existing SSTable for reading.
// Automatically detects format (new SST3 or original SSTB).
func OpenSSTable(path string, cache *BlockCache) (*SSTableReader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	reader := &SSTableReader{
		path:       path,
		file:       file,
		blockCache: cache,
	}

	// Read header to detect format
	header := make([]byte, 16)
	if _, err := file.ReadAt(header, 0); err != nil {
		file.Close()
		return nil, err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic == ssTableMagic {
		// New format with prefix compression support
		reader.isNewFormat = true
		flags := binary.BigEndian.Uint32(header[12:16])
		reader.usePrefixComp = (flags & 0x01) != 0
		if err := reader.loadMetadataNewFormat(); err != nil {
			file.Close()
			return nil, err
		}
	} else if magic == ssTableMagicOriginal {
		// Original format
		reader.isNewFormat = false
		reader.usePrefixComp = false
		if err := reader.loadMetadataOriginalFormat(); err != nil {
			file.Close()
			return nil, err
		}
	} else {
		file.Close()
		return nil, errors.New("invalid SSTable magic")
	}

	return reader, nil
}

// loadMetadataNewFormat loads metadata for new SST3 format.
func (r *SSTableReader) loadMetadataNewFormat() error {
	// Get file size
	stat, err := r.file.Stat()
	if err != nil {
		return err
	}
	fileSize := stat.Size()

	// Read footer
	footer := make([]byte, ssTableFooterSize)
	if _, err := r.file.ReadAt(footer, fileSize-ssTableFooterSize); err != nil {
		return err
	}

	// Verify footer magic
	footerMagicVal := binary.BigEndian.Uint64(footer[40:48])
	if footerMagicVal != uint64(ssTableMagic) {
		return errors.New("invalid footer magic")
	}

	// Parse footer
	metaIndexOffset := int64(binary.BigEndian.Uint64(footer[0:8]))
	metaIndexSize := int64(binary.BigEndian.Uint64(footer[8:16]))
	indexOffset := int64(binary.BigEndian.Uint64(footer[16:24]))
	indexSize := int64(binary.BigEndian.Uint64(footer[24:32]))
	r.entryCount = int64(binary.BigEndian.Uint64(footer[32:40]))

	// Load bloom filter from meta index
	if err := r.loadBloomFilterNewFormat(metaIndexOffset, metaIndexSize); err != nil {
		return err
	}

	// Load index
	if err := r.loadIndexNewFormat(indexOffset, indexSize); err != nil {
		return err
	}

	r.blockCount = len(r.index)

	// Set first/last keys from index
	if len(r.index) > 0 {
		r.lastKey = r.index[len(r.index)-1].Key
		// First key needs to be read from first block
		if err := r.loadFirstKey(); err != nil {
			// Non-fatal, just continue
		}
	}

	return nil
}

// loadBloomFilterNewFormat loads the bloom filter from meta index.
func (r *SSTableReader) loadBloomFilterNewFormat(offset, size int64) error {
	metaData := make([]byte, size)
	if _, err := r.file.ReadAt(metaData, offset); err != nil {
		return err
	}

	// Parse meta index
	if len(metaData) < 8 {
		return errors.New("meta index too small")
	}

	magic := binary.BigEndian.Uint32(metaData[0:4])
	if magic != metaIndexMagic {
		// Old format without meta index, bloom filter is at offset directly
		bloom, err := DeserializeBloomFilter(metaData)
		if err != nil {
			return err
		}
		r.bloom = bloom
		return nil
	}

	numEntries := binary.BigEndian.Uint32(metaData[4:8])
	pos := 8

	for i := uint32(0); i < numEntries; i++ {
		if pos >= len(metaData) {
			break
		}

		nameLen := int(metaData[pos])
		pos++

		if pos+nameLen+16 > len(metaData) {
			break
		}

		name := string(metaData[pos : pos+nameLen])
		pos += nameLen

		bloomOffset := int64(binary.BigEndian.Uint64(metaData[pos:]))
		pos += 8
		bloomSize := int64(binary.BigEndian.Uint64(metaData[pos:]))
		pos += 8

		if name == "filter.bloom" {
			bloomData := make([]byte, bloomSize)
			if _, err := r.file.ReadAt(bloomData, bloomOffset); err != nil {
				return err
			}
			bloom, err := DeserializeBloomFilter(bloomData)
			if err != nil {
				return err
			}
			r.bloom = bloom
			break
		}
	}

	if r.bloom == nil {
		// Create empty bloom filter if none found
		r.bloom = NewBloomFilter(1000, 0.01)
	}

	return nil
}

// loadIndexNewFormat loads the block index for new format.
func (r *SSTableReader) loadIndexNewFormat(offset, size int64) error {
	indexData := make([]byte, size)
	if _, err := r.file.ReadAt(indexData, offset); err != nil {
		return err
	}

	if len(indexData) < 4 {
		return errors.New("index too small")
	}

	numEntries := binary.BigEndian.Uint32(indexData[0:4])
	r.index = make([]IndexEntry, 0, numEntries)
	pos := 4

	for i := uint32(0); i < numEntries; i++ {
		if pos+4 > len(indexData) {
			break
		}

		keyLen := binary.BigEndian.Uint32(indexData[pos:])
		pos += 4

		if pos+int(keyLen)+16 > len(indexData) {
			break
		}

		key := make([]byte, keyLen)
		copy(key, indexData[pos:pos+int(keyLen)])
		pos += int(keyLen)

		entryOffset := int64(binary.BigEndian.Uint64(indexData[pos:]))
		pos += 8
		entrySize := int64(binary.BigEndian.Uint64(indexData[pos:]))
		pos += 8

		r.index = append(r.index, IndexEntry{
			Key:    key,
			Offset: entryOffset,
			Size:   entrySize,
		})
	}

	return nil
}

// loadFirstKey reads the first key from the first block.
func (r *SSTableReader) loadFirstKey() error {
	if len(r.index) == 0 {
		return nil
	}

	block, err := r.readBlock(0)
	if err != nil {
		return err
	}

	if r.isNewFormat {
		// New format (SST3) always uses PrefixBlockBuilder format,
		// regardless of whether prefix compression is enabled
		blockReader, err := NewPrefixBlockReader(block)
		if err != nil {
			return err
		}
		iter := blockReader.NewIterator()
		if iter.Next() {
			r.firstKey = append([]byte{}, iter.Entry().Key...)
		}
	} else {
		// Original format - read first entry directly
		if len(block) >= 4 {
			keyLen := binary.BigEndian.Uint32(block[0:4])
			if int(keyLen)+4 <= len(block) {
				r.firstKey = append([]byte{}, block[4:4+keyLen]...)
			}
		}
	}

	return nil
}

// loadMetadataOriginalFormat loads metadata for original SSTB format.
func (r *SSTableReader) loadMetadataOriginalFormat() error {
	// Read footer offset from end of file
	if _, err := r.file.Seek(-8, io.SeekEnd); err != nil {
		return err
	}

	offsetBuf := make([]byte, 8)
	if _, err := io.ReadFull(r.file, offsetBuf); err != nil {
		return err
	}
	footerOffset := int64(binary.BigEndian.Uint64(offsetBuf))

	// Read footer
	if _, err := r.file.Seek(footerOffset, io.SeekStart); err != nil {
		return err
	}

	footer := make([]byte, 64)
	if _, err := io.ReadFull(r.file, footer); err != nil {
		return err
	}

	magic := binary.BigEndian.Uint32(footer[0:4])
	if magic != footerMagic {
		return errors.New("invalid SSTable footer magic")
	}

	indexOffset := int64(binary.BigEndian.Uint64(footer[4:12]))
	bloomOffset := int64(binary.BigEndian.Uint64(footer[12:20]))
	r.entryCount = int64(binary.BigEndian.Uint64(footer[20:28]))
	r.blockCount = int(binary.BigEndian.Uint32(footer[28:32]))
	r.minTS = int64(binary.BigEndian.Uint64(footer[32:40]))
	r.maxTS = int64(binary.BigEndian.Uint64(footer[40:48]))
	firstKeyLen := binary.BigEndian.Uint32(footer[48:52])
	lastKeyLen := binary.BigEndian.Uint32(footer[52:56])

	// Read key range
	r.firstKey = make([]byte, firstKeyLen)
	r.lastKey = make([]byte, lastKeyLen)
	if _, err := io.ReadFull(r.file, r.firstKey); err != nil {
		return err
	}
	if _, err := io.ReadFull(r.file, r.lastKey); err != nil {
		return err
	}

	// Load bloom filter
	if _, err := r.file.Seek(bloomOffset, io.SeekStart); err != nil {
		return err
	}
	bloomData := make([]byte, footerOffset-bloomOffset)
	if _, err := io.ReadFull(r.file, bloomData); err != nil {
		return err
	}
	bloom, err := DeserializeBloomFilter(bloomData)
	if err != nil {
		return err
	}
	r.bloom = bloom

	// Load index
	if err := r.loadIndexOriginalFormat(indexOffset, bloomOffset); err != nil {
		return err
	}

	return nil
}

// loadIndexOriginalFormat loads the block index for original format.
func (r *SSTableReader) loadIndexOriginalFormat(offset, endOffset int64) error {
	if _, err := r.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}

	header := make([]byte, 8)
	if _, err := io.ReadFull(r.file, header); err != nil {
		return err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != indexMagic {
		return errors.New("invalid index magic")
	}

	count := binary.BigEndian.Uint32(header[4:8])
	r.index = make([]IndexEntry, 0, count)

	for i := uint32(0); i < count; i++ {
		keyLenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r.file, keyLenBuf); err != nil {
			return err
		}
		keyLen := binary.BigEndian.Uint32(keyLenBuf)

		key := make([]byte, keyLen)
		if _, err := io.ReadFull(r.file, key); err != nil {
			return err
		}

		offsetBuf := make([]byte, 16)
		if _, err := io.ReadFull(r.file, offsetBuf); err != nil {
			return err
		}

		r.index = append(r.index, IndexEntry{
			Key:    key,
			Offset: int64(binary.BigEndian.Uint64(offsetBuf[0:8])),
			Size:   int64(binary.BigEndian.Uint64(offsetBuf[8:16])),
		})
	}

	return nil
}

// Get retrieves an entry by key.
func (r *SSTableReader) Get(key []byte) (*Entry, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.closed {
		return nil, errors.New("SSTable is closed")
	}

	// Check bloom filter
	if !r.bloom.Contains(key) {
		return nil, nil
	}

	// Check key range (if available)
	if r.firstKey != nil && bytes.Compare(key, r.firstKey) < 0 {
		return nil, nil
	}
	if r.lastKey != nil && bytes.Compare(key, r.lastKey) > 0 {
		return nil, nil
	}

	// Binary search in index
	blockIdx := r.findBlock(key)
	if blockIdx < 0 {
		return nil, nil
	}

	// Read and search block
	block, err := r.readBlock(blockIdx)
	if err != nil {
		return nil, err
	}

	return r.searchBlock(block, key)
}

// findBlock finds the block that might contain the key.
func (r *SSTableReader) findBlock(key []byte) int {
	if r.isNewFormat {
		// New format: index entries have last key, find first block where lastKey >= key
		idx := sort.Search(len(r.index), func(i int) bool {
			return bytes.Compare(r.index[i].Key, key) >= 0
		})
		if idx >= len(r.index) {
			return -1
		}
		return idx
	}

	// Original format: index entries have first key
	idx := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].Key, key) > 0
	})
	return idx - 1
}

// readBlock reads a block from disk or cache.
func (r *SSTableReader) readBlock(idx int) ([]byte, error) {
	if idx < 0 || idx >= len(r.index) {
		return nil, errors.New("invalid block index")
	}

	entry := r.index[idx]
	cacheKey := fmt.Sprintf("%s:%d", r.path, entry.Offset)

	// Check cache
	if r.blockCache != nil {
		if block := r.blockCache.Get(cacheKey); block != nil {
			return block, nil
		}
	}

	if r.isNewFormat {
		return r.readBlockNewFormat(idx, cacheKey)
	}
	return r.readBlockOriginalFormat(idx, cacheKey)
}

// readBlockNewFormat reads a block in new format.
func (r *SSTableReader) readBlockNewFormat(idx int, cacheKey string) ([]byte, error) {
	entry := r.index[idx]

	// Read from disk
	data := make([]byte, entry.Size)
	if _, err := r.file.ReadAt(data, entry.Offset); err != nil {
		return nil, err
	}

	// Verify CRC and extract block data
	blockData, _, err := DecodeBlockWithTrailer(data)
	if err != nil {
		return nil, err
	}

	// Cache block
	if r.blockCache != nil {
		r.blockCache.Put(cacheKey, blockData)
	}

	return blockData, nil
}

// readBlockOriginalFormat reads a block in original format.
func (r *SSTableReader) readBlockOriginalFormat(idx int, cacheKey string) ([]byte, error) {
	entry := r.index[idx]

	// Read from disk
	if _, err := r.file.Seek(entry.Offset, io.SeekStart); err != nil {
		return nil, err
	}

	header := make([]byte, 12)
	if _, err := io.ReadFull(r.file, header); err != nil {
		return nil, err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != blockMagic {
		return nil, errors.New("invalid block magic")
	}

	size := binary.BigEndian.Uint32(header[4:8])
	expectedCRC := binary.BigEndian.Uint32(header[8:12])

	data := make([]byte, size)
	if _, err := io.ReadFull(r.file, data); err != nil {
		return nil, err
	}

	if crc32.ChecksumIEEE(data) != expectedCRC {
		return nil, errors.New("block CRC mismatch")
	}

	// Cache block
	if r.blockCache != nil {
		r.blockCache.Put(cacheKey, data)
	}

	return data, nil
}

// searchBlock searches for a key within a block.
func (r *SSTableReader) searchBlock(block []byte, key []byte) (*Entry, error) {
	if r.usePrefixComp {
		blockReader, err := NewPrefixBlockReader(block)
		if err != nil {
			return nil, err
		}
		return blockReader.Get(key)
	}

	// Original format (no prefix compression)
	return r.searchBlockOriginal(block, key)
}

// searchBlockOriginal searches a block without prefix compression.
func (r *SSTableReader) searchBlockOriginal(block []byte, key []byte) (*Entry, error) {
	offset := 0
	for offset < len(block) {
		if offset+4 > len(block) {
			break
		}

		keyLen := int(binary.BigEndian.Uint32(block[offset:]))
		offset += 4

		if offset+keyLen+4 > len(block) {
			break
		}

		entryKey := block[offset : offset+keyLen]
		offset += keyLen

		valueLen := int(binary.BigEndian.Uint32(block[offset:]))
		offset += 4

		if offset+valueLen+9 > len(block) {
			break
		}

		cmp := bytes.Compare(entryKey, key)
		if cmp == 0 {
			// Found - decode entry
			value := block[offset : offset+valueLen]
			offset += valueLen

			timestamp := int64(binary.BigEndian.Uint64(block[offset:]))
			offset += 8

			flags := block[offset]
			offset++

			entry := &Entry{
				Key:       append([]byte{}, entryKey...),
				Value:     append([]byte{}, value...),
				Timestamp: timestamp,
				Tombstone: flags&0x01 != 0,
			}

			if flags&0x02 != 0 && offset+8 <= len(block) {
				entry.TTL = int64(binary.BigEndian.Uint64(block[offset:]))
			}

			return entry, nil
		}

		if cmp > 0 {
			return nil, nil // Passed the key
		}

		// Skip value and metadata
		offset += valueLen + 9
		if block[offset-1]&0x02 != 0 && offset+8 <= len(block) {
			offset += 8 // Skip TTL
		}
		// Skip CRC in original format
		if offset+4 <= len(block) {
			offset += 4
		}
	}

	return nil, nil
}

// DecodeBlockEntry decodes a single entry from block data at the given offset.
// Returns the entry, number of bytes consumed, and any error.
// This is used by external iterators that need to decode entries from blocks.
func (r *SSTableReader) DecodeBlockEntry(data []byte) (*Entry, int, error) {
	if len(data) < 17 {
		return nil, 0, errors.New("entry too short")
	}

	offset := 0
	keyLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4

	if len(data) < offset+keyLen+4 {
		return nil, 0, errors.New("entry key truncated")
	}

	key := make([]byte, keyLen)
	copy(key, data[offset:offset+keyLen])
	offset += keyLen

	valueLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4

	if len(data) < offset+valueLen+9 {
		return nil, 0, errors.New("entry value truncated")
	}

	value := make([]byte, valueLen)
	copy(value, data[offset:offset+valueLen])
	offset += valueLen

	timestamp := int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8

	flags := data[offset]
	offset++

	entry := &Entry{
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
		Tombstone: flags&0x01 != 0,
	}

	if flags&0x02 != 0 {
		if len(data) < offset+8 {
			return nil, 0, errors.New("entry TTL truncated")
		}
		entry.TTL = int64(binary.BigEndian.Uint64(data[offset:]))
		offset += 8
	}

	offset += 4 // Skip CRC

	return entry, offset, nil
}

// Iterator returns an iterator over all entries.
func (r *SSTableReader) Iterator() Iterator {
	return &SSTableIterator{
		reader:   r,
		blockIdx: 0,
	}
}

// Acquire increments the reference count.
func (r *SSTableReader) Acquire() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	atomic.AddInt32(&r.refCount, 1)
	return true
}

// Release decrements the reference count.
func (r *SSTableReader) Release() {
	newCount := atomic.AddInt32(&r.refCount, -1)
	if newCount < 0 {
		atomic.StoreInt32(&r.refCount, 0)
		return
	}

	if newCount == 0 {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.pendingDel {
			os.Remove(r.path)
		}
	}
}

// RefCount returns the current reference count (for testing/debugging).
func (r *SSTableReader) RefCount() int32 {
	return atomic.LoadInt32(&r.refCount)
}

// Close closes the reader.
func (r *SSTableReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil
	}
	r.closed = true
	return r.file.Close()
}

// MarkForDeletion marks the file for deletion when all references are released.
func (r *SSTableReader) MarkForDeletion() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pendingDel = true
	if atomic.LoadInt32(&r.refCount) == 0 {
		os.Remove(r.path)
	}
}

// Path returns the file path.
func (r *SSTableReader) Path() string {
	return r.path
}

// FirstKey returns the first key in the SSTable.
func (r *SSTableReader) FirstKey() []byte {
	return r.firstKey
}

// LastKey returns the last key in the SSTable.
func (r *SSTableReader) LastKey() []byte {
	return r.lastKey
}

// Stats returns SSTable statistics.
func (r *SSTableReader) Stats() SSTableStats {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stat, _ := r.file.Stat()
	size := int64(0)
	if stat != nil {
		size = stat.Size()
	}

	return SSTableStats{
		Path:       r.path,
		Size:       size,
		EntryCount: r.entryCount,
		BlockCount: r.blockCount,
		MinTS:      r.minTS,
		MaxTS:      r.maxTS,
		FirstKey:   r.firstKey,
		LastKey:    r.lastKey,
		BloomStats: r.bloom.Stats(),
	}
}

// SSTableStats holds SSTable statistics.
type SSTableStats struct {
	Path       string
	Size       int64
	EntryCount int64
	BlockCount int
	MinTS      int64
	MaxTS      int64
	FirstKey   []byte
	LastKey    []byte
	BloomStats BloomFilterStats
}

// =============================================================================
// SSTABLE ITERATOR
// =============================================================================

// SSTableIterator iterates over SSTable entries.
type SSTableIterator struct {
	reader      *SSTableReader
	blockIdx    int
	blockReader *PrefixBlockReader
	blockIter   *PrefixBlockIterator
	blockData   []byte
	blockOff    int
	current     *Entry
	err         error
}

// Next advances to the next entry.
func (it *SSTableIterator) Next() bool {
	for {
		// Try to get next entry from current block
		if it.reader.usePrefixComp && it.blockIter != nil {
			if it.blockIter.Next() {
				it.current = it.blockIter.Entry()
				return true
			}
			if it.blockIter.Error() != nil {
				it.err = it.blockIter.Error()
				return false
			}
		} else if it.blockData != nil {
			entry, newOff, err := it.nextEntryOriginal()
			if err != nil {
				it.err = err
				return false
			}
			if entry != nil {
				it.current = entry
				it.blockOff = newOff
				return true
			}
		}

		// Load next block
		if it.blockIdx >= len(it.reader.index) {
			return false
		}

		block, err := it.reader.readBlock(it.blockIdx)
		if err != nil {
			it.err = err
			return false
		}
		it.blockIdx++

		if it.reader.usePrefixComp {
			blockReader, err := NewPrefixBlockReader(block)
			if err != nil {
				it.err = err
				return false
			}
			it.blockReader = blockReader
			it.blockIter = blockReader.NewIterator()
		} else {
			it.blockData = block
			it.blockOff = 0
		}
	}
}

// nextEntryOriginal reads the next entry from original format block.
func (it *SSTableIterator) nextEntryOriginal() (*Entry, int, error) {
	if it.blockOff >= len(it.blockData) {
		return nil, it.blockOff, nil
	}

	offset := it.blockOff

	if offset+4 > len(it.blockData) {
		return nil, len(it.blockData), nil
	}

	keyLen := int(binary.BigEndian.Uint32(it.blockData[offset:]))
	offset += 4

	if offset+keyLen+4 > len(it.blockData) {
		return nil, len(it.blockData), nil
	}

	key := make([]byte, keyLen)
	copy(key, it.blockData[offset:offset+keyLen])
	offset += keyLen

	valueLen := int(binary.BigEndian.Uint32(it.blockData[offset:]))
	offset += 4

	if offset+valueLen+9 > len(it.blockData) {
		return nil, len(it.blockData), nil
	}

	value := make([]byte, valueLen)
	copy(value, it.blockData[offset:offset+valueLen])
	offset += valueLen

	timestamp := int64(binary.BigEndian.Uint64(it.blockData[offset:]))
	offset += 8

	flags := it.blockData[offset]
	offset++

	entry := &Entry{
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
		Tombstone: flags&0x01 != 0,
	}

	if flags&0x02 != 0 {
		if offset+8 <= len(it.blockData) {
			entry.TTL = int64(binary.BigEndian.Uint64(it.blockData[offset:]))
			offset += 8
		}
	}

	// Skip CRC
	if offset+4 <= len(it.blockData) {
		offset += 4
	}

	return entry, offset, nil
}

// Entry returns the current entry.
func (it *SSTableIterator) Entry() *Entry {
	return it.current
}

// Error returns any error encountered.
func (it *SSTableIterator) Error() error {
	return it.err
}

// Close closes the iterator (releases resources).
func (it *SSTableIterator) Close() {
	it.blockData = nil
	it.current = nil
	it.blockReader = nil
	it.blockIter = nil
}

// Verify SSTableIterator implements Iterator interface
var _ Iterator = (*SSTableIterator)(nil)

// =============================================================================
// BLOCK CACHE
// =============================================================================

// BlockCache caches SSTable blocks in memory.
type BlockCache struct {
	mu      sync.RWMutex
	cache   map[string][]byte
	order   []string
	maxSize int64
	size    int64
}

// NewBlockCache creates a block cache.
func NewBlockCache(maxSize int64) *BlockCache {
	return &BlockCache{
		cache:   make(map[string][]byte),
		order:   make([]string, 0),
		maxSize: maxSize,
	}
}

// Get retrieves a block from cache.
func (c *BlockCache) Get(key string) []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cache[key]
}

// Put adds a block to cache.
func (c *BlockCache) Put(key string, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.cache[key]; exists {
		return
	}

	// Evict if necessary
	for c.size+int64(len(data)) > c.maxSize && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		if block, ok := c.cache[oldest]; ok {
			c.size -= int64(len(block))
			delete(c.cache, oldest)
		}
	}

	c.cache[key] = data
	c.order = append(c.order, key)
	c.size += int64(len(data))
}

// Clear clears the cache.
func (c *BlockCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache = make(map[string][]byte)
	c.order = nil
	c.size = 0
}

// =============================================================================
// SSTABLE MANAGER
// =============================================================================

// SSTableManager manages multiple SSTable files.
type SSTableManager struct {
	dir        string
	tables     []*SSTableReader
	blockCache *BlockCache
	mu         sync.RWMutex
	nextID     uint64
}

// NewSSTableManager creates an SSTable manager.
func NewSSTableManager(dir string, cacheSize int64) (*SSTableManager, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	mgr := &SSTableManager{
		dir:        dir,
		tables:     make([]*SSTableReader, 0),
		blockCache: NewBlockCache(cacheSize),
	}

	// Load existing SSTables
	if err := mgr.loadExisting(); err != nil {
		return nil, err
	}

	return mgr, nil
}

// loadExisting loads existing SSTable files.
func (m *SSTableManager) loadExisting() error {
	files, err := filepath.Glob(filepath.Join(m.dir, "*.sst"))
	if err != nil {
		return err
	}

	sort.Strings(files) // Sort by name for consistent ordering

	for _, file := range files {
		reader, err := OpenSSTable(file, m.blockCache)
		if err != nil {
			continue // Skip corrupt files
		}
		m.tables = append(m.tables, reader)
	}

	return nil
}

// FlushMemtable writes a memtable to a new SSTable.
func (m *SSTableManager) FlushMemtable(mem *Memtable) error {
	m.mu.Lock()
	id := m.nextID
	m.nextID++
	m.mu.Unlock()

	path := filepath.Join(m.dir, fmt.Sprintf("%016d.sst", id))
	writer, err := NewSSTableWriter(path, ssTableBlockSize, uint64(mem.Count()))
	if err != nil {
		return err
	}

	// Write entries in sorted order
	entries := mem.Entries()
	for _, entry := range entries {
		if err := writer.Add(entry); err != nil {
			writer.Close()
			os.Remove(path)
			return err
		}
	}

	if err := writer.Close(); err != nil {
		os.Remove(path)
		return err
	}

	// Open for reading
	reader, err := OpenSSTable(path, m.blockCache)
	if err != nil {
		return err
	}

	m.mu.Lock()
	m.tables = append(m.tables, reader)
	m.mu.Unlock()

	return nil
}

// Get searches all SSTables for a key (newest first).
func (m *SSTableManager) Get(key []byte) (*Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Search from newest to oldest
	for i := len(m.tables) - 1; i >= 0; i-- {
		entry, err := m.tables[i].Get(key)
		if err != nil {
			return nil, err
		}
		if entry != nil {
			return entry, nil
		}
	}

	return nil, nil
}

// Tables returns all SSTable readers.
func (m *SSTableManager) Tables() []*SSTableReader {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]*SSTableReader, len(m.tables))
	copy(result, m.tables)
	return result
}

// Count returns the number of SSTables.
func (m *SSTableManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.tables)
}

// Compact compacts multiple SSTables into one.
func (m *SSTableManager) Compact(tables []*SSTableReader) error {
	if len(tables) < 2 {
		return nil
	}

	m.mu.Lock()
	id := m.nextID
	m.nextID++
	m.mu.Unlock()

	path := filepath.Join(m.dir, fmt.Sprintf("%016d.sst", id))

	// Estimate total entries
	var totalEntries uint64
	for _, t := range tables {
		totalEntries += uint64(t.entryCount)
	}

	writer, err := NewSSTableWriter(path, ssTableBlockSize, totalEntries)
	if err != nil {
		return err
	}

	// Merge using iterators
	if err := m.mergeWrite(writer, tables); err != nil {
		writer.Close()
		os.Remove(path)
		return err
	}

	if err := writer.Close(); err != nil {
		os.Remove(path)
		return err
	}

	// Open new table
	newTable, err := OpenSSTable(path, m.blockCache)
	if err != nil {
		return err
	}

	// Replace old tables with new
	m.mu.Lock()
	defer m.mu.Unlock()

	// Remove old tables from list
	oldPaths := make(map[string]bool)
	for _, t := range tables {
		oldPaths[t.path] = true
	}

	newTables := make([]*SSTableReader, 0)
	for _, t := range m.tables {
		if !oldPaths[t.path] {
			newTables = append(newTables, t)
		}
	}
	newTables = append(newTables, newTable)
	m.tables = newTables

	// Close old files and mark them for deletion
	for _, t := range tables {
		t.Close()
		t.MarkForDeletion()
	}

	return nil
}

// mergeWrite performs a merge-sort write of multiple SSTables.
func (m *SSTableManager) mergeWrite(writer *SSTableWriter, tables []*SSTableReader) error {
	iterators := make([]Iterator, len(tables))
	for i, t := range tables {
		iterators[i] = t.Iterator()
	}

	// Initialize iterators
	active := make([]int, 0, len(iterators))
	for i, it := range iterators {
		if it.Next() {
			active = append(active, i)
		}
	}

	lastKey := []byte{}
	var lastEntry *Entry

	for len(active) > 0 {
		// Find minimum key
		minIdx := active[0]
		for _, idx := range active[1:] {
			if bytes.Compare(iterators[idx].Entry().Key, iterators[minIdx].Entry().Key) < 0 {
				minIdx = idx
			}
		}

		entry := iterators[minIdx].Entry()

		// Handle duplicate keys (keep latest timestamp)
		if bytes.Equal(entry.Key, lastKey) {
			if entry.Timestamp > lastEntry.Timestamp {
				lastEntry = entry
			}
		} else {
			// Write previous entry
			if lastEntry != nil && !lastEntry.Tombstone && !lastEntry.IsExpired() {
				if err := writer.Add(lastEntry); err != nil {
					return err
				}
			}
			lastKey = append(lastKey[:0], entry.Key...)
			lastEntry = entry
		}

		// Advance iterator
		if !iterators[minIdx].Next() {
			// Remove from active list
			newActive := make([]int, 0, len(active)-1)
			for _, idx := range active {
				if idx != minIdx {
					newActive = append(newActive, idx)
				}
			}
			active = newActive
		}
	}

	// Write last entry
	if lastEntry != nil && !lastEntry.Tombstone && !lastEntry.IsExpired() {
		if err := writer.Add(lastEntry); err != nil {
			return err
		}
	}

	return nil
}

// Close closes all SSTables.
func (m *SSTableManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, t := range m.tables {
		t.Close()
	}
	m.tables = nil
	return nil
}
