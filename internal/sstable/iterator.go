package sstable

import (
	"sort"

	"lsmstore/internal/ikey"
)

// Iterator walks a table in ikey.Compare order, holding one data block in
// memory at a time. It is not safe for concurrent use, but any number of
// iterators may read the same Reader.
type Iterator struct {
	r     *Reader
	block int    // index of the data block being read
	rest  []byte // the part of that block not decoded yet
	cur   entry
	valid bool
	err   error // sticky: once reading fails, the iterator stays invalid
}

// NewIterator returns an iterator that is not positioned yet; call Seek before
// use. The Reader must stay open while the iterator is used.
func (r *Reader) NewIterator() *Iterator {
	return &Iterator{r: r}
}

// Seek positions the iterator at the first entry that is not less than
// (key, seq).
func (it *Iterator) Seek(key []byte, seq uint64) {
	it.valid = false
	if it.err != nil {
		return
	}
	index := it.r.index
	i := sort.Search(len(index), func(i int) bool {
		return ikey.Compare(index[i].lastKey, index[i].lastSeq, key, seq) >= 0
	})
	if i == len(index) {
		return // sorts after everything in the table
	}
	if !it.load(i) {
		return
	}
	for it.decode() {
		if ikey.Compare(it.cur.key, it.cur.seq, key, seq) >= 0 {
			return
		}
	}
	// The index promised an entry at or after the target in this block.
	it.fail(ErrCorrupt)
}

// Next advances to the following entry. It does nothing if the iterator is
// not Valid.
func (it *Iterator) Next() {
	if !it.valid {
		return
	}
	if len(it.rest) == 0 {
		next := it.block + 1
		if next == len(it.r.index) {
			it.valid = false
			return
		}
		if !it.load(next) {
			return
		}
	}
	it.decode()
}

// load reads data block i. A table has no empty blocks, so one is corrupt.
func (it *Iterator) load(i int) bool {
	blk, err := it.r.readBlock(it.r.index[i].block)
	if err == nil && len(blk.data) == 0 {
		err = ErrCorrupt
	}
	if err != nil {
		it.fail(err)
		return false
	}
	it.block, it.rest = i, blk.data
	return true
}

// decode makes the next entry of the current block the current one. It returns
// false if the block is used up or damaged.
func (it *Iterator) decode() bool {
	it.valid = false
	if len(it.rest) == 0 {
		return false
	}
	e, rest, err := decodeEntry(it.rest)
	if err != nil {
		it.fail(err)
		return false
	}
	it.cur, it.rest, it.valid = e, rest, true
	return true
}

func (it *Iterator) fail(err error) {
	it.valid = false
	if it.err == nil {
		it.err = err
	}
}

// Valid reports whether the iterator is positioned at an entry.
func (it *Iterator) Valid() bool { return it.valid }

// Key, Seq, Kind and Value read the current entry and must only be called
// when Valid. The returned slices must not be modified.
func (it *Iterator) Key() []byte     { return it.cur.key }
func (it *Iterator) Seq() uint64     { return it.cur.seq }
func (it *Iterator) Kind() ikey.Kind { return it.cur.kind }
func (it *Iterator) Value() []byte   { return it.cur.value }

// Err returns the error that stopped the iterator, or nil at a normal end.
func (it *Iterator) Err() error { return it.err }
