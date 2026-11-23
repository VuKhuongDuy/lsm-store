package memtable

import (
	"math/rand/v2"

	"lsmstore/internal/ikey"
)

const (
	maxHeight = 12 // maximum number of levels a node can have
	branching = 4  // probability of gaining one more level is 1/branching
)

// node is one entry in the skip list.
// next[i] is the following node at level i; len(next) is the node's height.
type node struct {
	key   []byte
	seq   uint64
	kind  ikey.Kind
	value []byte
	next  []*node
}

// before reports whether n sorts before (key, seq) under ikey.Compare.
func (n *node) before(key []byte, seq uint64) bool {
	return ikey.Compare(n.key, n.seq, key, seq) < 0
}

// skipList is a raw skip list. It is NOT safe for concurrent use; locking is
// the Memtable's job. It does not copy key/value: it stores the slices it is
// given, so the caller (Memtable) must copy them first.
type skipList struct {
	head   *node // dummy node carrying no data, always maxHeight tall
	height int   // height of the tallest real node (>= 1)
}

func newSkipList() *skipList {
	return &skipList{
		head:   &node{next: make([]*node, maxHeight)},
		height: 1,
	}
}

// randomHeight flips a "coin" to pick a height: 1 with probability 3/4,
// 2 with 3/16, and so on, capped at maxHeight.
func randomHeight() int {
	h := 1
	for h < maxHeight && rand.IntN(branching) == 0 {
		h++
	}
	return h
}

// findGE returns the first node that is not less than (key, seq) under
// ikey.Compare, or nil if there is none. If prev is non-nil, prev[level] is
// set to the node just before that position at each level 0..height-1
// (used by insert).
func (s *skipList) findGE(key []byte, seq uint64, prev *[maxHeight]*node) *node {
	x := s.head
	for level := s.height - 1; level >= 0; level-- {
		// Move right while the next node is still smaller than (key, seq);
		// drop down a level once it is not.
		for {
			next := x.next[level]
			if next == nil || !next.before(key, seq) {
				break
			}
			x = next
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

// insert adds an entry. The pair (key, seq) must not already exist: every
// write gets its own seq, so this always holds when used through Memtable.
func (s *skipList) insert(key []byte, seq uint64, kind ikey.Kind, value []byte) {
	var prev [maxHeight]*node
	s.findGE(key, seq, &prev)

	h := randomHeight()
	if h > s.height {
		// Levels above the current height have no real nodes yet, so the
		// predecessor at those levels is the head.
		for level := s.height; level < h; level++ {
			prev[level] = s.head
		}
		s.height = h
	}

	n := &node{
		key:   key,
		seq:   seq,
		kind:  kind,
		value: value,
		next:  make([]*node, h),
	}
	// Splice n between prev[level] and its successor at every level.
	for level := 0; level < h; level++ {
		n.next[level] = prev[level].next[level]
		prev[level].next[level] = n
	}
}

// first returns the first node in order, or nil if the list is empty.
func (s *skipList) first() *node {
	return s.head.next[0]
}
