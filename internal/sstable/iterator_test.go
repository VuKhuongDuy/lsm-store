package sstable

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// drain collects entries from the iterator's current position to the end.
func drain(it *Iterator) []entry {
	var got []entry
	for ; it.Valid(); it.Next() {
		got = append(got, entry{key: it.Key(), seq: it.Seq(), kind: it.Kind(), value: it.Value()})
	}
	return got
}

func assertEntries(t *testing.T, got, want []entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if !bytes.Equal(g.key, w.key) || g.seq != w.seq || g.kind != w.kind || !bytes.Equal(g.value, w.value) {
			t.Fatalf("entry %d = %q/%d, want %q/%d", i, g.key, g.seq, w.key, w.seq)
		}
	}
}

func TestIteratorReadsEverything(t *testing.T) {
	entries := genEntries(500) // many data blocks
	it := newTable(t, entries).NewIterator()
	if it.Valid() {
		t.Fatal("Valid before Seek")
	}
	it.Seek(nil, ^uint64(0))
	assertEntries(t, drain(it), entries)
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestIteratorSeek(t *testing.T) {
	entries := genEntries(500)
	it := newTable(t, entries).NewIterator()

	// Every stored position, including the first and last of each block.
	for i, e := range entries {
		it.Seek(e.key, e.seq)
		if !it.Valid() || !bytes.Equal(it.Key(), e.key) || it.Seq() != e.seq {
			t.Fatalf("Seek to entry %d landed elsewhere", i)
		}
	}
	// A key between two stored ones, then read to the end.
	it.Seek([]byte("key00001"), ^uint64(0))
	first := sort.Search(len(entries), func(i int) bool { return string(entries[i].key) > "key00001" })
	assertEntries(t, drain(it), entries[first:])

	it.Seek([]byte("zzz"), ^uint64(0))
	if it.Valid() || it.Err() != nil {
		t.Fatalf("past the end: Valid = %v, Err = %v", it.Valid(), it.Err())
	}
}

func TestIteratorReportsCorruptBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := paddedEntries(12, 1000) // about three data blocks
	writeTable(t, path, entries)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[6000] ^= 0xFF // inside the second data block
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	it := openTable(t, path).NewIterator()
	it.Seek(nil, ^uint64(0))
	got := drain(it)
	if !errors.Is(it.Err(), ErrCorrupt) {
		t.Fatalf("Err = %v, want ErrCorrupt", it.Err())
	}
	if len(got) == 0 || len(got) >= len(entries) {
		t.Fatalf("got %d entries, want only those before the damaged block", len(got))
	}
	assertEntries(t, got, entries[:len(got)])

	it.Seek(nil, ^uint64(0)) // the error is sticky
	if it.Valid() {
		t.Fatal("Valid again after an error")
	}
}
