package sstable

import (
	"os"
	"path/filepath"
	"testing"
)

func TestKeyRangeAndSizes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != 0 {
		t.Fatalf("empty writer Size = %d", w.Size())
	}
	entries := paddedEntries(12, 1000) // several blocks
	for _, e := range entries {
		before := w.Size()
		if err := w.Add(e.key, e.seq, e.kind, e.value); err != nil {
			t.Fatal(err)
		}
		if w.Size() < before+1000 {
			t.Fatalf("Size grew from %d to %d for a 1000 byte value", before, w.Size())
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	r := openTable(t, path)
	if r.FileSize() != fi.Size() {
		t.Errorf("FileSize = %d, want %d", r.FileSize(), fi.Size())
	}
	smallest, err := r.Smallest()
	if err != nil || string(smallest) != "key000" {
		t.Errorf("Smallest = %q, %v; want key000", smallest, err)
	}
	if got := string(r.Largest()); got != "key011" {
		t.Errorf("Largest = %q, want key011", got)
	}
}
