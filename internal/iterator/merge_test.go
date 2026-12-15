package iterator

import (
	"errors"
	"slices"
	"testing"

	"lsmstore/internal/ikey"
	"lsmstore/internal/memtable"
	"lsmstore/internal/sstable"
)

// The real sources must satisfy the interface.
var (
	_ Iterator = (*memtable.Iterator)(nil)
	_ Iterator = (*sstable.Iterator)(nil)
	_ Iterator = (*Merging)(nil)
)

type item struct {
	key string
	seq uint64
}

// fake is a sorted in-memory source. If failAt >= 0, reaching that index
// puts it into the failed state.
type fake struct {
	items  []item
	pos    int
	failAt int
	err    error
}

var errBroken = errors.New("broken source")

func source(items ...item) *fake { return &fake{items: items, pos: len(items), failAt: -1} }

func (f *fake) check() {
	if f.failAt >= 0 && f.pos >= f.failAt {
		f.err = errBroken
	}
}

func (f *fake) Seek(key []byte, seq uint64) {
	for f.pos = 0; f.pos < len(f.items); f.pos++ {
		if ikey.Compare([]byte(f.items[f.pos].key), f.items[f.pos].seq, key, seq) >= 0 {
			break
		}
	}
	f.check()
}

func (f *fake) Next()           { f.pos++; f.check() }
func (f *fake) Valid() bool     { return f.err == nil && f.pos < len(f.items) }
func (f *fake) Key() []byte     { return []byte(f.items[f.pos].key) }
func (f *fake) Seq() uint64     { return f.items[f.pos].seq }
func (f *fake) Kind() ikey.Kind { return ikey.KindPut }
func (f *fake) Value() []byte   { return nil }
func (f *fake) Err() error      { return f.err }

func drain(m *Merging) []item {
	var got []item
	for ; m.Valid(); m.Next() {
		got = append(got, item{string(m.Key()), m.Seq()})
	}
	return got
}

func TestMergingOrder(t *testing.T) {
	m := NewMerging(
		source(item{"b", 7}, item{"d", 8}),
		source(item{"a", 1}, item{"b", 2}, item{"c", 3}),
		source(), // empty
		source(item{"a", 5}),
	)
	if m.Valid() {
		t.Fatal("Valid before Seek")
	}
	m.Seek(nil, ^uint64(0))
	want := []item{{"a", 5}, {"a", 1}, {"b", 7}, {"b", 2}, {"c", 3}, {"d", 8}}
	if got := drain(m); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	m.Seek([]byte("b"), 2) // seeking again, backwards or forwards, must work
	if got := drain(m); !slices.Equal(got, want[3:]) {
		t.Fatalf("after Seek(b, 2): got %v, want %v", got, want[3:])
	}
}

func TestMergingNoSources(t *testing.T) {
	m := NewMerging()
	m.Seek(nil, ^uint64(0))
	m.Next()
	if m.Valid() || m.Err() != nil {
		t.Fatalf("Valid = %v, Err = %v", m.Valid(), m.Err())
	}
}

func TestMergingStopsOnSourceError(t *testing.T) {
	for failAt := 0; failAt <= 1; failAt++ { // fails on Seek, then on Next
		bad := source(item{"a", 2}, item{"c", 3})
		bad.failAt = failAt
		m := NewMerging(bad, source(item{"a", 1}, item{"b", 4}))
		m.Seek(nil, ^uint64(0))
		got := drain(m)
		if !errors.Is(m.Err(), errBroken) {
			t.Fatalf("failAt %d: Err = %v", failAt, m.Err())
		}
		// Nothing that sorts after the failure point may be returned.
		if len(got) > failAt {
			t.Fatalf("failAt %d: returned %v after the source failed", failAt, got)
		}
	}
}
