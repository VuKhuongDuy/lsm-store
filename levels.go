package lsmstore

import (
	"bytes"
	"cmp"
	"slices"
	"sort"

	"lsmstore/internal/ikey"
)

// numLevels is the number of levels, L0 to L6.
const numLevels = 7

// levels holds the tables of the database.
//
// L0 tables come straight from flushes, so their key ranges may overlap; they
// are ordered newest first. In every other level the ranges do not overlap, and
// the tables are ordered by key. Data in a level is newer than data for the
// same key in any level below it.
type levels [numLevels][]*table

// add puts t into the given level, keeping the level's order.
func (l *levels) add(level int, t *table) {
	compare := func(a, b *table) int { return bytes.Compare(a.Largest(), b.Largest()) }
	if level == 0 {
		compare = func(a, b *table) int { return cmp.Compare(b.num, a.num) }
	}
	i, _ := slices.BinarySearchFunc(l[level], t, compare)
	l[level] = slices.Insert(l[level], i, t)
}

// remove takes the given tables out of every level.
func (l *levels) remove(tables []*table) {
	for level := range l {
		l[level] = slices.DeleteFunc(l[level], func(t *table) bool { return slices.Contains(tables, t) })
	}
}

// clone returns a copy that later changes to l do not affect.
func (l *levels) clone() levels {
	var c levels
	for level := range l {
		c[level] = slices.Clone(l[level])
	}
	return c
}

// all returns every table, newer data before older.
func (l *levels) all() []*table {
	var all []*table
	for _, tables := range l {
		all = append(all, tables...)
	}
	return all
}

// release drops the database's reference to every table. It returns the first
// error from closing one.
func (l *levels) release() error {
	var first error
	for _, t := range l.all() {
		if err := t.release(); first == nil {
			first = err
		}
	}
	return first
}

// find returns the only table of a level below L0 that can hold key, or nil.
func (l *levels) find(level int, key []byte) *table {
	tables := l[level]
	i := sort.Search(len(tables), func(i int) bool { return bytes.Compare(tables[i].Largest(), key) >= 0 })
	if i == len(tables) {
		return nil
	}
	return tables[i]
}

// get looks key up from the newest data to the oldest. The first entry found
// decides, tombstone or not.
func (l *levels) get(key []byte, seq uint64) (value []byte, kind ikey.Kind, ok bool, err error) {
	for _, t := range l[0] {
		if value, kind, ok, err = t.Get(key, seq); ok || err != nil {
			return value, kind, ok, err
		}
	}
	for level := 1; level < numLevels; level++ {
		if t := l.find(level, key); t != nil {
			if value, kind, ok, err = t.Get(key, seq); ok || err != nil {
				return value, kind, ok, err
			}
		}
	}
	return nil, 0, false, nil
}
