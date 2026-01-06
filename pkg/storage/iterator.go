// Package storage provides the LSM-tree storage engine.
package storage

import (
	"bytes"
	"container/heap"
)

// Iterator is the interface for iterating over entries.
type Iterator interface {
	// Next advances to the next entry. Returns false when exhausted.
	Next() bool
	// Entry returns the current entry.
	Entry() *Entry
	// Error returns any error encountered during iteration.
	Error() error
	// Close releases resources held by the iterator.
	Close()
}

// RangeOptions configures range query behavior.
type RangeOptions struct {
	// Start is the inclusive start key. If nil, starts from the beginning.
	Start []byte
	// End is the exclusive end key. If nil, continues to the end.
	End []byte
	// Limit is the maximum number of entries to return. 0 = no limit.
	Limit int
	// Reverse iterates in reverse order (not implemented yet).
	Reverse bool
}

// PrefixOptions configures prefix query behavior.
type PrefixOptions struct {
	// Prefix is the key prefix to match.
	Prefix []byte
	// Limit is the maximum number of entries to return. 0 = no limit.
	Limit int
}

// ScanResult holds the result of a range or prefix scan.
type ScanResult struct {
	Entries    []*Entry
	Count      int
	HasMore    bool   // True if more entries exist beyond limit
	NextCursor []byte // Key to use for pagination
}

// mergeIterator merges multiple iterators into a single sorted stream.
// It handles duplicate keys by keeping the entry with the highest timestamp.
type mergeIterator struct {
	iters   []Iterator
	heap    *iterHeap
	current *Entry
	lastKey []byte
	err     error
	closed  bool
}

// iterHeapItem wraps an iterator with its current entry for heap operations.
type iterHeapItem struct {
	iter  Iterator
	entry *Entry
	index int // Original index for stable sorting
}

// iterHeap is a min-heap of iterator items ordered by key.
type iterHeap []*iterHeapItem

func (h iterHeap) Len() int { return len(h) }

func (h iterHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].entry.Key, h[j].entry.Key)
	if cmp != 0 {
		return cmp < 0
	}
	// Same key: prefer higher timestamp (newer data)
	if h[i].entry.Timestamp != h[j].entry.Timestamp {
		return h[i].entry.Timestamp > h[j].entry.Timestamp
	}
	// Same timestamp: prefer lower index (memtable over SSTable)
	return h[i].index < h[j].index
}

func (h iterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *iterHeap) Push(x interface{}) {
	*h = append(*h, x.(*iterHeapItem))
}

func (h *iterHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[0 : n-1]
	return item
}

// newMergeIterator creates a new merge iterator from multiple iterators.
// Iterators should be ordered from newest to oldest (memtable first, then SSTables).
func newMergeIterator(iters []Iterator) *mergeIterator {
	mi := &mergeIterator{
		iters: iters,
		heap:  &iterHeap{},
	}
	heap.Init(mi.heap)

	// Initialize heap with first entry from each iterator
	for i, iter := range iters {
		if iter.Next() {
			heap.Push(mi.heap, &iterHeapItem{
				iter:  iter,
				entry: iter.Entry(),
				index: i,
			})
		}
		if iter.Error() != nil {
			mi.err = iter.Error()
			return mi
		}
	}

	return mi
}

// Next advances to the next unique key.
func (mi *mergeIterator) Next() bool {
	if mi.err != nil || mi.closed {
		return false
	}

	for mi.heap.Len() > 0 {
		// Pop the smallest key
		item := heap.Pop(mi.heap).(*iterHeapItem)
		entry := item.entry

		// Advance this iterator
		if item.iter.Next() {
			item.entry = item.iter.Entry()
			heap.Push(mi.heap, item)
		}
		if item.iter.Error() != nil {
			mi.err = item.iter.Error()
			return false
		}

		// Skip if same key as last (already processed)
		if mi.lastKey != nil && bytes.Equal(entry.Key, mi.lastKey) {
			continue
		}

		// Skip tombstones and expired entries
		if entry.Tombstone || entry.IsExpired() {
			mi.lastKey = append(mi.lastKey[:0], entry.Key...)
			continue
		}

		mi.current = entry
		mi.lastKey = append(mi.lastKey[:0], entry.Key...)
		return true
	}

	return false
}

// Entry returns the current entry.
func (mi *mergeIterator) Entry() *Entry {
	return mi.current
}

// Error returns any error encountered.
func (mi *mergeIterator) Error() error {
	return mi.err
}

// Close closes all underlying iterators.
func (mi *mergeIterator) Close() {
	if mi.closed {
		return
	}
	mi.closed = true
	for _, iter := range mi.iters {
		iter.Close()
	}
}

// rangeIterator wraps an iterator with range bounds.
type rangeIterator struct {
	iter    Iterator
	start   []byte
	end     []byte
	started bool
	done    bool
}

// newRangeIterator creates a range-bounded iterator.
func newRangeIterator(iter Iterator, start, end []byte) *rangeIterator {
	return &rangeIterator{
		iter:  iter,
		start: start,
		end:   end,
	}
}

// Next advances to the next entry within range.
func (ri *rangeIterator) Next() bool {
	if ri.done {
		return false
	}

	for ri.iter.Next() {
		entry := ri.iter.Entry()

		// Skip entries before start
		if ri.start != nil && bytes.Compare(entry.Key, ri.start) < 0 {
			continue
		}

		// Stop at end
		if ri.end != nil && bytes.Compare(entry.Key, ri.end) >= 0 {
			ri.done = true
			return false
		}

		ri.started = true
		return true
	}

	ri.done = true
	return false
}

// Entry returns the current entry.
func (ri *rangeIterator) Entry() *Entry {
	return ri.iter.Entry()
}

// Error returns any error encountered.
func (ri *rangeIterator) Error() error {
	return ri.iter.Error()
}

// Close closes the underlying iterator.
func (ri *rangeIterator) Close() {
	ri.iter.Close()
}

// prefixIterator wraps an iterator with prefix matching.
type prefixIterator struct {
	iter   Iterator
	prefix []byte
	done   bool
}

// newPrefixIterator creates a prefix-bounded iterator.
func newPrefixIterator(iter Iterator, prefix []byte) *prefixIterator {
	return &prefixIterator{
		iter:   iter,
		prefix: prefix,
	}
}

// Next advances to the next entry with matching prefix.
func (pi *prefixIterator) Next() bool {
	if pi.done {
		return false
	}

	for pi.iter.Next() {
		entry := pi.iter.Entry()

		// Skip entries before prefix
		if bytes.Compare(entry.Key, pi.prefix) < 0 {
			continue
		}

		// Stop when prefix no longer matches
		if !bytes.HasPrefix(entry.Key, pi.prefix) {
			pi.done = true
			return false
		}

		return true
	}

	pi.done = true
	return false
}

// Entry returns the current entry.
func (pi *prefixIterator) Entry() *Entry {
	return pi.iter.Entry()
}

// Error returns any error encountered.
func (pi *prefixIterator) Error() error {
	return pi.iter.Error()
}

// Close closes the underlying iterator.
func (pi *prefixIterator) Close() {
	pi.iter.Close()
}

// limitIterator wraps an iterator with a count limit.
type limitIterator struct {
	iter    Iterator
	limit   int
	count   int
	hasMore bool
}

// newLimitIterator creates a count-limited iterator.
func newLimitIterator(iter Iterator, limit int) *limitIterator {
	return &limitIterator{
		iter:  iter,
		limit: limit,
	}
}

// Next advances to the next entry up to the limit.
func (li *limitIterator) Next() bool {
	if li.limit > 0 && li.count >= li.limit {
		// Check if there are more entries
		if li.iter.Next() {
			li.hasMore = true
		}
		return false
	}

	if li.iter.Next() {
		li.count++
		return true
	}
	return false
}

// Entry returns the current entry.
func (li *limitIterator) Entry() *Entry {
	return li.iter.Entry()
}

// Error returns any error encountered.
func (li *limitIterator) Error() error {
	return li.iter.Error()
}

// Close closes the underlying iterator.
func (li *limitIterator) Close() {
	li.iter.Close()
}

// HasMore returns true if more entries exist beyond the limit.
func (li *limitIterator) HasMore() bool {
	return li.hasMore
}

// Count returns the number of entries returned.
func (li *limitIterator) Count() int {
	return li.count
}

// sstableRangeIterator adapts SSTableIterator to start from a specific key.
// Handles both prefix-compressed and original format SSTables.
type sstableRangeIterator struct {
	reader    *SSTableReader
	blockIdx  int
	blockData []byte
	blockOff  int
	current   *Entry
	startKey  []byte
	started   bool
	err       error
	acquired  bool // True if we hold a reference to the reader

	// For prefix compression support
	blockReader *PrefixBlockReader
	blockIter   *PrefixBlockIterator
}

// newSSTableRangeIterator creates an iterator that starts from a specific key.
// The iterator acquires a reference to the reader to prevent file deletion during iteration.
func newSSTableRangeIterator(reader *SSTableReader, startKey []byte) *sstableRangeIterator {
	iter := &sstableRangeIterator{
		reader:   reader,
		startKey: startKey,
	}

	// Acquire a reference to prevent the file from being deleted
	if reader.Acquire() {
		iter.acquired = true
	}

	if startKey != nil {
		// Find the block that might contain startKey
		iter.blockIdx = reader.findBlock(startKey)
		if iter.blockIdx < 0 {
			iter.blockIdx = 0
		}
	}

	return iter
}

// Next advances to the next entry.
func (it *sstableRangeIterator) Next() bool {
	for {
		// Handle prefix compression format
		if it.reader.usePrefixComp && it.blockIter != nil {
			if it.blockIter.Next() {
				entry := it.blockIter.Entry()

				// Skip entries before start key
				if !it.started && it.startKey != nil {
					if bytes.Compare(entry.Key, it.startKey) < 0 {
						continue
					}
					it.started = true
				}

				it.current = entry
				return true
			}
			if it.blockIter.Error() != nil {
				it.err = it.blockIter.Error()
				return false
			}
			// Fall through to load next block
			it.blockIter = nil
		} else if !it.reader.usePrefixComp && it.blockData != nil {
			// Handle original format
			if it.blockOff < len(it.blockData) {
				entry, size, err := it.reader.DecodeBlockEntry(it.blockData[it.blockOff:])
				if err != nil {
					it.err = err
					return false
				}
				it.blockOff += size

				// Skip entries before start key
				if !it.started && it.startKey != nil {
					if bytes.Compare(entry.Key, it.startKey) < 0 {
						continue
					}
					it.started = true
				}

				it.current = entry
				return true
			}
		}

		// Load next block if needed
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

// Entry returns the current entry.
func (it *sstableRangeIterator) Entry() *Entry {
	return it.current
}

// Error returns any error encountered.
func (it *sstableRangeIterator) Error() error {
	return it.err
}

// Close releases the reference to the SSTable reader.
func (it *sstableRangeIterator) Close() {
	if it.acquired {
		it.reader.Release()
		it.acquired = false
	}
	it.blockData = nil
	it.blockReader = nil
	it.blockIter = nil
}

// skipListRangeIterator adapts SkipListIterator to start from a specific key.
type skipListRangeIterator struct {
	sl       *SkipList
	current  *skipListNode
	startKey []byte
	started  bool
	closed   bool // Prevents double-unlock panic
}

// newSkipListRangeIterator creates an iterator that starts from a specific key.
func newSkipListRangeIterator(sl *SkipList, startKey []byte) *skipListRangeIterator {
	sl.mu.RLock()
	iter := &skipListRangeIterator{
		sl:       sl,
		current:  sl.head,
		startKey: startKey,
	}

	// Seek to start position if specified
	if startKey != nil {
		for i := sl.level - 1; i >= 0; i-- {
			for iter.current.next[i] != nil && bytes.Compare(iter.current.next[i].entry.Key, startKey) < 0 {
				iter.current = iter.current.next[i]
			}
		}
	}

	return iter
}

// Next advances to the next entry.
func (it *skipListRangeIterator) Next() bool {
	if it.closed || it.current.next[0] == nil {
		return false
	}
	it.current = it.current.next[0]
	return true
}

// Entry returns the current entry.
func (it *skipListRangeIterator) Entry() *Entry {
	return it.current.entry
}

// Error returns nil (skiplist doesn't produce errors).
func (it *skipListRangeIterator) Error() error {
	return nil
}

// Close releases the read lock.
// Safe to call multiple times.
func (it *skipListRangeIterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	it.sl.mu.RUnlock()
}
