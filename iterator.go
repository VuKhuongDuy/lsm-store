package lsmstore

import (
	"bytes"
	"fmt"

	"lsmstore/internal/ikey"
	"lsmstore/internal/iterator"
)

// Iterator walks the keys of a range in ascending order. It shows the database
// as it was when the iterator was created: later writes and flushes do not
// change what it returns.
//
// It holds no lock between calls, so the DB may be written to while scanning.
// An Iterator must not be used by more than one goroutine at a time.
type Iterator struct {
	db       *DB
	merged   *iterator.Merging
	tables   []*table // held open until Close
	start    []byte   // inclusive; nil means from the first key
	end      []byte   // exclusive; nil means to the last key
	snapshot uint64   // entries with a larger sequence number are invisible

	decided    []byte // the last user key whose outcome is settled
	key, value []byte // the current pair, nil when there is none
	started    bool
	closed     bool
	err        error
}

// NewIterator returns an iterator over the keys in [start, end). A nil bound
// leaves that side open. Call Next to reach the first key, and Close when done:
// until then the iterator keeps the memtables it started with alive.
func (db *DB) NewIterator(start, end []byte) (*Iterator, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}

	// Every place that can hold data. Nothing is read from disk yet.
	sources := []iterator.Iterator{db.mem.NewIterator()}
	if db.imm != nil {
		sources = append(sources, db.imm.NewIterator())
	}
	tables := db.levels.all()
	for _, t := range tables {
		t.ref()
		sources = append(sources, t.NewIterator())
	}
	return &Iterator{
		db:     db,
		merged: iterator.NewMerging(sources...),
		tables: tables,
		// Clone keeps nil (open) and empty apart.
		start:    bytes.Clone(start),
		end:      bytes.Clone(end),
		snapshot: db.lastSeq,
	}, nil
}

// Next moves to the next key and reports whether there is one. The first call
// moves to the first key. When it returns false, check Err.
func (it *Iterator) Next() bool {
	it.key, it.value = nil, nil
	if it.closed || it.err != nil {
		return false
	}
	// Held for the whole step, as in Get: Close cannot close the tables while
	// they are being read, and a busy writer cannot keep the step from ending.
	it.db.mu.RLock()
	defer it.db.mu.RUnlock()
	if it.db.closed {
		it.err = ErrClosed
		return false
	}

	m := it.merged
	if !it.started {
		it.started = true
		m.Seek(it.start, it.snapshot)
	}
	for ; m.Valid(); m.Next() {
		key := m.Key()
		if it.end != nil && bytes.Compare(key, it.end) >= 0 {
			break
		}
		if m.Seq() > it.snapshot {
			continue // written after the iterator was created
		}
		if len(it.decided) > 0 && bytes.Equal(key, it.decided) {
			continue // an older version
		}
		// The newest visible version of a key decides it, tombstone or not.
		it.decided = append(it.decided[:0], key...)
		if m.Kind() == ikey.KindDelete {
			continue
		}
		it.key, it.value = bytes.Clone(key), bytes.Clone(m.Value())
		m.Next()
		return true
	}
	if err := m.Err(); err != nil {
		it.err = fmt.Errorf("lsmstore: read table: %w", err)
	}
	return false
}

// Key returns the current key, or nil if Next did not return true. The slice
// is the caller's own copy.
func (it *Iterator) Key() []byte { return it.key }

// Value returns the current value, or nil if Next did not return true. The
// slice is the caller's own copy; an empty value is non-nil.
func (it *Iterator) Value() []byte { return it.value }

// Err returns the error that ended the scan, or nil if it reached the end.
func (it *Iterator) Err() error { return it.err }

// Close releases the iterator and returns Err. It is safe to call twice.
func (it *Iterator) Close() error {
	if !it.closed {
		for _, t := range it.tables {
			// Nothing was written to these files, so closing cannot lose data.
			_ = t.release()
		}
	}
	it.closed, it.tables = true, nil
	it.key, it.value, it.merged = nil, nil, nil
	return it.err
}
