package storage

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	maxLevel    = 32
	probability = 0.25
)

// Entry represents a key-value entry with metadata.
type Entry struct {
	Key       []byte
	Value     []byte
	Timestamp int64  // Logical timestamp for versioning
	Tombstone bool   // True if this is a deletion marker
	TTL       int64  // Time-to-live in nanoseconds, 0 = no expiry
}

// IsExpired checks if the entry has expired.
func (e *Entry) IsExpired() bool {
	if e.TTL == 0 {
		return false
	}
	return time.Now().UnixNano() > e.Timestamp+e.TTL
}

// Size returns the approximate memory size of the entry.
func (e *Entry) Size() int64 {
	return int64(len(e.Key) + len(e.Value) + 24) // 24 bytes for metadata
}

// skipListNode represents a node in the skip list.
type skipListNode struct {
	entry *Entry
	next  []*skipListNode
}

// SkipList is a concurrent skip list implementation for the memtable.
type SkipList struct {
	head   *skipListNode
	level  int
	size   int64
	count  int64
	mu     sync.RWMutex
	rng    *rand.Rand
}

// NewSkipList creates a new skip list.
func NewSkipList() *SkipList {
	return &SkipList{
		head: &skipListNode{
			next: make([]*skipListNode, maxLevel),
		},
		level: 1,
		rng:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// randomLevel generates a random level for a new node.
func (sl *SkipList) randomLevel() int {
	level := 1
	for level < maxLevel && sl.rng.Float64() < probability {
		level++
	}
	return level
}

// Put inserts or updates an entry.
func (sl *SkipList) Put(entry *Entry) {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	update := make([]*skipListNode, maxLevel)
	current := sl.head

	for i := sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && bytes.Compare(current.next[i].entry.Key, entry.Key) < 0 {
			current = current.next[i]
		}
		update[i] = current
	}

	// Check if key exists
	if current.next[0] != nil && bytes.Equal(current.next[0].entry.Key, entry.Key) {
		oldSize := current.next[0].entry.Size()
		current.next[0].entry = entry
		atomic.AddInt64(&sl.size, entry.Size()-oldSize)
		return
	}

	// Insert new node
	level := sl.randomLevel()
	if level > sl.level {
		for i := sl.level; i < level; i++ {
			update[i] = sl.head
		}
		sl.level = level
	}

	node := &skipListNode{
		entry: entry,
		next:  make([]*skipListNode, level),
	}

	for i := 0; i < level; i++ {
		node.next[i] = update[i].next[i]
		update[i].next[i] = node
	}

	atomic.AddInt64(&sl.size, entry.Size())
	atomic.AddInt64(&sl.count, 1)
}

// Get retrieves an entry by key (excludes tombstones and expired entries).
func (sl *SkipList) Get(key []byte) *Entry {
	entry := sl.GetRaw(key)
	if entry == nil {
		return nil
	}
	if entry.Tombstone || entry.IsExpired() {
		return nil
	}
	return entry
}

// GetRaw retrieves an entry by key, including tombstones and expired entries.
// This is used by the replication layer to get the actual stored entry.
func (sl *SkipList) GetRaw(key []byte) *Entry {
	sl.mu.RLock()
	defer sl.mu.RUnlock()

	current := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && bytes.Compare(current.next[i].entry.Key, key) < 0 {
			current = current.next[i]
		}
	}

	if current.next[0] != nil && bytes.Equal(current.next[0].entry.Key, key) {
		return current.next[0].entry
	}
	return nil
}

// Delete marks a key as deleted with a tombstone.
func (sl *SkipList) Delete(key []byte, timestamp int64) {
	entry := &Entry{
		Key:       key,
		Timestamp: timestamp,
		Tombstone: true,
	}
	sl.Put(entry)
}

// Range returns all entries in the given key range [start, end).
func (sl *SkipList) Range(start, end []byte) []*Entry {
	sl.mu.RLock()
	defer sl.mu.RUnlock()

	var entries []*Entry
	current := sl.head

	// Find start position
	for i := sl.level - 1; i >= 0; i-- {
		for current.next[i] != nil && bytes.Compare(current.next[i].entry.Key, start) < 0 {
			current = current.next[i]
		}
	}

	// Collect entries in range
	current = current.next[0]
	for current != nil {
		if end != nil && bytes.Compare(current.entry.Key, end) >= 0 {
			break
		}
		if !current.entry.Tombstone && !current.entry.IsExpired() {
			entries = append(entries, current.entry)
		}
		current = current.next[0]
	}

	return entries
}

// Iterator returns an iterator over all entries.
func (sl *SkipList) Iterator() *SkipListIterator {
	sl.mu.RLock()
	return &SkipListIterator{
		sl:      sl,
		current: sl.head,
	}
}

// SkipListIterator iterates over skip list entries.
type SkipListIterator struct {
	sl      *SkipList
	current *skipListNode
}

// Next advances to the next entry.
func (it *SkipListIterator) Next() bool {
	if it.current.next[0] == nil {
		return false
	}
	it.current = it.current.next[0]
	return true
}

// Entry returns the current entry.
func (it *SkipListIterator) Entry() *Entry {
	return it.current.entry
}

// Close releases the read lock.
func (it *SkipListIterator) Close() {
	it.sl.mu.RUnlock()
}

// Size returns the approximate memory usage.
func (sl *SkipList) Size() int64 {
	return atomic.LoadInt64(&sl.size)
}

// Count returns the number of entries.
func (sl *SkipList) Count() int64 {
	return atomic.LoadInt64(&sl.count)
}

// Memtable is an in-memory buffer backed by a skip list.
type Memtable struct {
	id        uint64
	skipList  *SkipList
	maxSize   int64
	createdAt time.Time
	frozen    atomic.Bool
	bloom     *BloomFilter
}

// NewMemtable creates a new memtable.
func NewMemtable(id uint64, maxSize int64) *Memtable {
	return &Memtable{
		id:        id,
		skipList:  NewSkipList(),
		maxSize:   maxSize,
		createdAt: time.Now(),
		bloom:     NewBloomFilter(100000, 0.01),
	}
}

// Put adds an entry to the memtable.
func (m *Memtable) Put(key, value []byte, timestamp int64) error {
	if m.frozen.Load() {
		return ErrMemtableFrozen
	}

	entry := &Entry{
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
	}
	m.skipList.Put(entry)
	m.bloom.Add(key)
	return nil
}

// PutWithTTL adds an entry with TTL.
func (m *Memtable) PutWithTTL(key, value []byte, timestamp int64, ttl time.Duration) error {
	if m.frozen.Load() {
		return ErrMemtableFrozen
	}

	entry := &Entry{
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
		TTL:       int64(ttl),
	}
	m.skipList.Put(entry)
	m.bloom.Add(key)
	return nil
}

// Get retrieves a value from the memtable (excludes tombstones and expired).
func (m *Memtable) Get(key []byte) (*Entry, bool) {
	// Check bloom filter first
	if !m.bloom.Contains(key) {
		return nil, false
	}
	
	entry := m.skipList.Get(key)
	if entry == nil {
		return nil, false
	}
	return entry, true
}

// GetRaw retrieves a value from the memtable, including tombstones and expired.
// This is used by the replication layer to get the actual stored entry.
func (m *Memtable) GetRaw(key []byte) (*Entry, bool) {
	// Check bloom filter first
	if !m.bloom.Contains(key) {
		return nil, false
	}
	
	entry := m.skipList.GetRaw(key)
	if entry == nil {
		return nil, false
	}
	return entry, true
}

// Delete marks a key as deleted.
func (m *Memtable) Delete(key []byte, timestamp int64) error {
	if m.frozen.Load() {
		return ErrMemtableFrozen
	}

	m.skipList.Delete(key, timestamp)
	m.bloom.Add(key)
	return nil
}

// ShouldFlush returns true if memtable should be flushed.
func (m *Memtable) ShouldFlush() bool {
	return m.skipList.Size() >= m.maxSize
}

// Freeze prevents further writes to the memtable.
func (m *Memtable) Freeze() {
	m.frozen.Store(true)
}

// IsFrozen returns true if memtable is frozen.
func (m *Memtable) IsFrozen() bool {
	return m.frozen.Load()
}

// Size returns current memory usage.
func (m *Memtable) Size() int64 {
	return m.skipList.Size()
}

// Count returns number of entries.
func (m *Memtable) Count() int64 {
	return m.skipList.Count()
}

// Iterator returns an iterator over entries.
func (m *Memtable) Iterator() *SkipListIterator {
	return m.skipList.Iterator()
}

// ID returns the memtable ID.
func (m *Memtable) ID() uint64 {
	return m.id
}

// Entries returns all entries sorted by key.
func (m *Memtable) Entries() []*Entry {
	var entries []*Entry
	iter := m.Iterator()
	defer iter.Close()
	
	for iter.Next() {
		entries = append(entries, iter.Entry())
	}
	return entries
}

// MemtableStats holds memtable statistics.
type MemtableStats struct {
	ID           uint64
	Size         int64
	Count        int64
	MaxSize      int64
	Frozen       bool
	CreatedAt    time.Time
	Age          time.Duration
	BloomStats   BloomFilterStats
}

// Stats returns memtable statistics.
func (m *Memtable) Stats() MemtableStats {
	return MemtableStats{
		ID:         m.id,
		Size:       m.skipList.Size(),
		Count:      m.skipList.Count(),
		MaxSize:    m.maxSize,
		Frozen:     m.frozen.Load(),
		CreatedAt:  m.createdAt,
		Age:        time.Since(m.createdAt),
		BloomStats: m.bloom.Stats(),
	}
}

// unsafeString converts bytes to string without allocation.
func unsafeString(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}
