package lsmstore

import (
	"path/filepath"
	"sync/atomic"

	"lsmstore/internal/sstable"
)

// table is an open table file.
//
// The DB holds one reference while the table is part of the database, and each
// iterator that reads it holds another. The file is closed when the last one is
// released. A table that compaction replaced is deleted at once: on Unix the
// open file stays readable until it is closed.
type table struct {
	*sstable.Reader
	num  uint64
	refs atomic.Int32

	smallest []byte // filled on demand, by the compaction goroutine only
}

// openTable opens the numbered table in dir. The caller owns one reference.
func openTable(dir string, num uint64) (*table, error) {
	r, err := sstable.Open(filepath.Join(dir, tableName(num)))
	if err != nil {
		return nil, err
	}
	t := &table{Reader: r, num: num}
	t.refs.Store(1)
	return t, nil
}

func (t *table) ref() { t.refs.Add(1) }

// release drops one reference, closing the file if it was the last.
func (t *table) release() error {
	if t.refs.Add(-1) == 0 {
		return t.Reader.Close()
	}
	return nil
}

// smallestKey returns the table's smallest user key, reading it the first time.
func (t *table) smallestKey() ([]byte, error) {
	if t.smallest == nil {
		key, err := t.Reader.Smallest()
		if err != nil {
			return nil, err
		}
		t.smallest = key
	}
	return t.smallest, nil
}
