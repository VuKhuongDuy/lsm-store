// Package iterator merges sorted sources of internal keys.
package iterator

import (
	"container/heap"

	"lsmstore/internal/ikey"
)

// Iterator walks entries in ikey.Compare order.
type Iterator interface {
	// Seek positions at the first entry that is not less than (key, seq).
	Seek(key []byte, seq uint64)
	Next()
	Valid() bool
	// Key, Seq, Kind and Value must only be called when Valid.
	Key() []byte
	Seq() uint64
	Kind() ikey.Kind
	Value() []byte
	// Err returns the error that stopped the iterator, or nil at a normal end.
	Err() error
}

// Merging presents several iterators as one. It returns every entry of every
// source, in order, without dropping old versions or tombstones.
//
// If any source fails, the whole Merging stops: carrying on without it could
// return an old value whose deletion was in the failed source.
type Merging struct {
	children []Iterator
	heap     minHeap // the sources that are still Valid; the smallest is first
	err      error   // sticky
}

// NewMerging returns a merged view of children. Call Seek before use.
func NewMerging(children ...Iterator) *Merging {
	return &Merging{children: children}
}

// Seek positions every source, then picks the smallest entry.
func (m *Merging) Seek(key []byte, seq uint64) {
	m.heap = m.heap[:0]
	if m.err != nil {
		return
	}
	for _, c := range m.children {
		c.Seek(key, seq)
		if c.Valid() {
			m.heap = append(m.heap, c)
		} else if err := c.Err(); err != nil {
			m.fail(err)
			return
		}
	}
	heap.Init(&m.heap)
}

// Next advances to the following entry. It does nothing if not Valid.
func (m *Merging) Next() {
	if !m.Valid() {
		return
	}
	top := m.heap[0]
	top.Next()
	switch {
	case top.Valid():
		heap.Fix(&m.heap, 0) // it may no longer be the smallest
	case top.Err() != nil:
		m.fail(top.Err())
	default:
		heap.Pop(&m.heap) // this source is used up
	}
}

func (m *Merging) fail(err error) {
	m.err = err
	m.heap = m.heap[:0]
}

// Valid reports whether there is a current entry.
func (m *Merging) Valid() bool { return len(m.heap) > 0 }

func (m *Merging) Key() []byte     { return m.heap[0].Key() }
func (m *Merging) Seq() uint64     { return m.heap[0].Seq() }
func (m *Merging) Kind() ikey.Kind { return m.heap[0].Kind() }
func (m *Merging) Value() []byte   { return m.heap[0].Value() }

// Err returns the first error reported by a source.
func (m *Merging) Err() error { return m.err }

// minHeap orders iterators by their current entry.
type minHeap []Iterator

func (h minHeap) Len() int { return len(h) }
func (h minHeap) Less(i, j int) bool {
	return ikey.Compare(h[i].Key(), h[i].Seq(), h[j].Key(), h[j].Seq()) < 0
}
func (h minHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(x any)   { *h = append(*h, x.(Iterator)) }
func (h *minHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
