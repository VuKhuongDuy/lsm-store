package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"lsmstore/internal/ikey"
)

func filterOf(keys ...string) []byte {
	var hashes []uint64
	for _, k := range keys {
		hashes = append(hashes, keyHash([]byte(k)))
	}
	return buildFilter(hashes)
}

// The filter is stored on disk, so neither the hash nor the bit layout may change.
func TestFilterFormatIsStable(t *testing.T) {
	for key, want := range map[string]uint64{"": 0xefd01f60ba992926, "a": 0x82a2a958a9bece5b} {
		if got := keyHash([]byte(key)); got != want {
			t.Errorf("keyHash(%q) = %#x, want %#x", key, got, want)
		}
	}
	want := []byte{0x00, 0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 7}
	if got := filterOf("a"); !bytes.Equal(got, want) {
		t.Errorf("filter of \"a\" = %#v, want %#v", got, want)
	}
}

func TestFilterAccuracy(t *testing.T) {
	for _, n := range []int{1, 10, 1000, 10000} {
		var keys []string
		for i := 0; i < n; i++ {
			keys = append(keys, fmt.Sprintf("key%06d", 2*i))
		}
		f, err := parseFilter(filterOf(keys...))
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			if !f.mayContain([]byte(k)) {
				t.Fatalf("n=%d: false negative for %q", n, k)
			}
		}
		falsePositives := 0
		for i := 0; i < 10000; i++ {
			if f.mayContain(fmt.Appendf(nil, "key%06d", 2*i+1)) {
				falsePositives++
			}
		}
		if falsePositives > 300 { // 3% of 10000; about 1% is expected
			t.Errorf("n=%d: %d false positives in 10000", n, falsePositives)
		}
	}
}

func TestParseFilterRejectsNonsense(t *testing.T) {
	for _, bad := range [][]byte{nil, {}, {7}, {0xFF, 0}, {0xFF, 31}} {
		if _, err := parseFilter(bad); !errors.Is(err, ErrCorrupt) {
			t.Errorf("parseFilter(%v) = %v, want ErrCorrupt", bad, err)
		}
	}
	if !bloomFilter(nil).mayContain([]byte("a")) {
		t.Error("a missing filter must not rule anything out")
	}
}

// footerWithFilter builds a footer that points at both an index and a filter.
func footerWithFilter(index, filter handle) []byte {
	return encodeFooter(index, filter, 1)
}

func openBytes(t *testing.T, data []byte) (*Reader, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "table.sst")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path)
	if err == nil {
		t.Cleanup(func() { r.Close() })
	}
	return r, err
}

func TestTableWithoutFilterStillReads(t *testing.T) {
	var data, index blockBuilder
	data.add([]byte("a"), 1, ikey.KindPut, []byte("v"))
	raw := bytes.Clone(data.finish())
	index.add([]byte("a"), 1, ikey.KindPut, handle{offset: 0, size: uint64(len(raw))}.encode())
	idx := index.finish()

	file := append(raw, idx...)
	file = append(file, makeFooter(uint64(len(raw)), uint64(len(idx)), testMagic)...)
	r, err := openBytes(t, file)
	if err != nil {
		t.Fatal(err)
	}
	if v, _, ok, err := r.Get([]byte("a"), 1); err != nil || !ok || string(v) != "v" {
		t.Fatalf("Get = %q, %v, %v", v, ok, err)
	}
}

func TestBadFilterRejected(t *testing.T) {
	seal := func(contents ...byte) []byte {
		b := blockBuilder{buf: contents}
		return b.finishRaw()
	}
	var empty blockBuilder
	index := empty.finish() // a valid index block with no entries

	const body = 100 // bytes in front of the index block
	tests := []struct {
		name   string
		filter handle
		block  []byte // written at offset 0
	}{
		{"huge size", handle{0, 1 << 40}, nil},
		{"overlaps the index", handle{body - 4, 8}, nil},
		{"offset plus size overflows", handle{^uint64(0) - 10, 100}, nil},
		{"smaller than a checksum", handle{0, 2}, nil},
		{"wrong checksum", handle{0, 20}, nil},
		{"no probe count", handle{0, 5}, seal(7)},
		{"zero probes", handle{0, 6}, seal(0xFF, 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := make([]byte, body)
			copy(file, tt.block)
			file = append(file, index...)
			file = append(file, footerWithFilter(handle{body, uint64(len(index))}, tt.filter)...)
			var err error
			alloc := allocatedBy(func() { _, err = openBytes(t, file) })
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Open error = %v, want ErrCorrupt", err)
			}
			if alloc > 1<<20 {
				t.Fatalf("Open allocated %d bytes", alloc)
			}
		})
	}
}

func TestFilterCountsEachKeyOnce(t *testing.T) {
	var entries []entry
	for seq := 1000; seq >= 1; seq-- {
		entries = append(entries, entry{key: []byte("a"), seq: uint64(seq), kind: ikey.KindPut})
	}
	r := newTable(t, entries)
	if len(r.filter) != 9 { // 64 bits and the probe count
		t.Fatalf("filter is %d bytes, want 9", len(r.filter))
	}
}

func TestGetSkipsBlocksTheFilterRulesOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := genEntries(2000) // includes keys that only have a tombstone
	writeTable(t, path, entries)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range openTable(t, path).index {
		raw[e.block.offset] ^= 0xFF
	}
	r, err := openBytes(t, raw)
	if err != nil {
		t.Fatal(err)
	}

	// A stored key is never ruled out.
	for _, e := range entries {
		if _, _, _, err := r.Get(e.key, ^uint64(0)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Get(%q) = %v; the filter skipped a key that is there", e.key, err)
		}
	}
	// An absent key almost never reaches the disk.
	reads := 0
	for i := 0; i < 1000; i++ {
		if _, _, ok, err := r.Get(fmt.Appendf(nil, "key%05d", 2*i+1), ^uint64(0)); err != nil {
			reads++
		} else if ok {
			t.Fatal("found an absent key")
		}
	}
	if reads > 30 {
		t.Fatalf("%d of 1000 absent keys read a block", reads)
	}
}

func BenchmarkGetAbsent(b *testing.B) {
	path := filepath.Join(b.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		b.Fatal(err)
	}
	for _, e := range genEntries(20000) {
		if err := w.Add(e.key, e.seq, e.kind, e.value); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		b.Fatal(err)
	}
	r, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(fmt.Appendf(nil, "key%05d", 2*(i%10000)+1), ^uint64(0))
	}
}
