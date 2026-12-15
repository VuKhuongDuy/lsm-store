// Package memtable implements the in-memory write buffer of LSMStore.
package memtable

import (
	"bytes"
	"sync"

	"lsmstore/internal/ikey"
)

// entryOverhead is the fixed per-entry cost added to ApproximateSize on top
// of len(key)+len(value), to account for the node, seq, kind and pointers.
const entryOverhead = 40

// Memtable is an ordered in-memory table of entries sorted by ikey.Compare.
// It is safe for one writer and many concurrent readers; in practice a
// sync.RWMutex makes it safe for any number of goroutines.
type Memtable struct {
	mu   sync.RWMutex
	list *skipList
	size int
}

// New returns an empty Memtable.
func New() *Memtable {
	return &Memtable{list: newSkipList()}
}

// clone returns a copy of b that is never nil, so an empty value stays a
// non-nil empty slice.
func clone(b []byte) []byte {
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

// Put stores an entry. key and value are copied, so the caller may reuse or
// modify its slices afterwards. seq must be unique per write.
func (m *Memtable) Put(seq uint64, kind ikey.Kind, key, value []byte) {
	k, v := clone(key), clone(value)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.list.insert(k, seq, kind, v)
	m.size += len(k) + len(v) + entryOverhead
}

// Get returns the newest entry for key whose seq is <= snapshotSeq.
// ok is false if there is no such entry. If kind is ikey.KindDelete the key
// was deleted as of that snapshot. The returned value slice belongs to the
// memtable and must not be modified by the caller.
func (m *Memtable) Get(key []byte, snapshotSeq uint64) (value []byte, kind ikey.Kind, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Entries of one key are ordered newest first, so the first entry that is
	// not less than (key, snapshotSeq) is the newest one visible to the snapshot.
	n := m.list.findGE(key, snapshotSeq, nil)
	if n == nil || !bytes.Equal(n.key, key) {
		return nil, 0, false
	}
	return n.value, n.kind, true
}

// ApproximateSize returns the estimated memory used by all entries:
// the sum of len(key)+len(value)+40 per entry.
func (m *Memtable) ApproximateSize() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// Iterator walks the memtable in ikey.Compare order.
// Each step takes the read lock, so it can run alongside a writer.
// Entries inserted while iterating may or may not be seen.
type Iterator struct {
	m   *Memtable
	cur *node
}

// NewIterator returns an iterator that is not positioned yet;
// call SeekToFirst before use.
func (m *Memtable) NewIterator() *Iterator {
	return &Iterator{m: m}
}

// SeekToFirst positions the iterator at the first entry.
func (it *Iterator) SeekToFirst() {
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()
	it.cur = it.m.list.first()
}

// Seek positions the iterator at the first entry that is not less than
// (key, seq): the newest version of key visible at seq, or what follows it.
func (it *Iterator) Seek(key []byte, seq uint64) {
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()
	it.cur = it.m.list.findGE(key, seq, nil)
}

// Err always returns nil: reading memory cannot fail. It is there so that
// memtables and tables can be merged through one interface.
func (it *Iterator) Err() error { return nil }

// Next advances to the following entry. It does nothing if the iterator is
// not Valid.
func (it *Iterator) Next() {
	if it.cur == nil {
		return
	}
	it.m.mu.RLock()
	defer it.m.mu.RUnlock()
	it.cur = it.cur.next[0]
}

// Valid reports whether the iterator is positioned at an entry.
func (it *Iterator) Valid() bool { return it.cur != nil }

// Key, Seq, Kind and Value read the current entry and must only be called
// when Valid. Nodes are immutable once inserted, so no lock is needed.
// The returned slices belong to the memtable and must not be modified.
func (it *Iterator) Key() []byte     { return it.cur.key }
func (it *Iterator) Seq() uint64     { return it.cur.seq }
func (it *Iterator) Kind() ikey.Kind { return it.cur.kind }
func (it *Iterator) Value() []byte   { return it.cur.value }
