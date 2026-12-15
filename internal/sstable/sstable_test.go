package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"lsmstore/internal/ikey"
)

// The footer layout is spelled out here, independently of the implementation,
// so that an accidental change of the on-disk format fails a test.
const (
	testFooterSize = 52
	testMagic      = uint64(0x4C534D5353540002)
)

// genEntries returns n entries sorted by ikey.Compare. Keys use even numbers
// only, so there is always an absent key between two stored ones. Some keys
// have two versions; some entries are deletes or have empty values.
func genEntries(n int) []entry {
	entries := make([]entry, 0, n)
	var seq uint64
	for k := 0; len(entries) < n; k++ {
		key := []byte(fmt.Sprintf("key%05d", 2*k))
		versions := 1
		if k%3 == 0 && len(entries)+2 <= n {
			versions = 2
		}
		// Newest first, as ikey.Compare orders them.
		for v := versions; v >= 1; v-- {
			e := entry{key: key, seq: seq + uint64(v), kind: ikey.KindPut}
			e.value = []byte(fmt.Sprintf("value-of-seq-%08d", e.seq))
			switch {
			case k%13 == 5:
				e.kind, e.value = ikey.KindDelete, nil
			case k%11 == 7:
				e.value = []byte{}
			}
			entries = append(entries, e)
		}
		seq += uint64(versions)
	}
	return entries
}

// paddedEntries returns n single-version entries with values of valueSize bytes.
func paddedEntries(n, valueSize int) []entry {
	entries := make([]entry, n)
	for i := range entries {
		entries[i] = entry{
			key:   []byte(fmt.Sprintf("key%03d", i)),
			seq:   uint64(i + 1),
			kind:  ikey.KindPut,
			value: bytes.Repeat([]byte{byte('a' + i%26)}, valueSize),
		}
	}
	return entries
}

// writeTable builds a table at path from entries.
func writeTable(t *testing.T, path string, entries []entry) {
	t.Helper()
	w, err := NewWriter(path)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for i, e := range entries {
		if err := w.Add(e.key, e.seq, e.kind, e.value); err != nil {
			t.Fatalf("Add #%d: %v", i, err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}
}

// openTable opens the table at path and closes it when the test ends.
func openTable(t *testing.T, path string) *Reader {
	t.Helper()
	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// newTable writes entries to a fresh file and opens it.
func newTable(t *testing.T, entries []entry) *Reader {
	t.Helper()
	path := filepath.Join(t.TempDir(), "table.sst")
	writeTable(t, path, entries)
	return openTable(t, path)
}

// assertFound checks that reading at e's own seq returns exactly e.
func assertFound(t *testing.T, r *Reader, e entry) {
	t.Helper()
	value, kind, ok, err := r.Get(e.key, e.seq)
	if err != nil || !ok {
		t.Fatalf("Get(%q,%d) = ok %v, err %v", e.key, e.seq, ok, err)
	}
	if kind != e.kind || !bytes.Equal(value, e.value) {
		t.Fatalf("Get(%q,%d) = %q, kind %v; want %q, kind %v",
			e.key, e.seq, value, kind, e.value, e.kind)
	}
}

// assertAbsent checks that no entry of key is visible at snapshot.
func assertAbsent(t *testing.T, r *Reader, key string, snapshot uint64) {
	t.Helper()
	value, kind, ok, err := r.Get([]byte(key), snapshot)
	if err != nil || ok {
		t.Fatalf("Get(%q,%d) = %q, kind %v, ok %v, err %v; want not found",
			key, snapshot, value, kind, ok, err)
	}
}

func TestWriterRejectsOutOfOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	add := func(key string, seq uint64) error {
		return w.Add([]byte(key), seq, ikey.KindPut, []byte("v"))
	}

	if err := add("b", 5); err != nil {
		t.Fatalf("first Add: %v", err)
	}
	rejected := []struct {
		name string
		key  string
		seq  uint64
	}{
		{"smaller key", "a", 9},
		{"same key and seq", "b", 5},
		{"same key, newer seq sorts earlier", "b", 6},
	}
	for _, c := range rejected {
		if err := add(c.key, c.seq); !errors.Is(err, ErrOutOfOrder) {
			t.Fatalf("%s: Add error = %v, want ErrOutOfOrder", c.name, err)
		}
	}

	// A rejected Add must leave the writer usable and write nothing.
	if err := add("b", 4); err != nil {
		t.Fatalf("older version of the same key: %v", err)
	}
	if err := add("c", 100); err != nil {
		t.Fatalf("larger key: %v", err)
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	r := openTable(t, path)
	assertAbsent(t, r, "a", 100)
	if r.MaxSeq() != 100 {
		t.Fatalf("MaxSeq = %d, want 100 (rejected entries must not count)", r.MaxSeq())
	}
}

func TestWriterNeedsEntries(t *testing.T) {
	w, err := NewWriter(filepath.Join(t.TempDir(), "table.sst"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()

	if err := w.Finish(); !errors.Is(err, ErrNoEntries) {
		t.Fatalf("Finish with no entries = %v, want ErrNoEntries", err)
	}
}

func TestAbortRemovesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add([]byte("a"), 1, ikey.KindPut, []byte("v")); err != nil {
		t.Fatal(err)
	}
	w.Abort()

	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file still exists after Abort: %v", err)
	}
}

func TestWriterDoesNotKeepCallerSlices(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}

	// The caller reuses the same two buffers for every Add. The writer must
	// copy whatever it remembers, including the last key of each block.
	entries := paddedEntries(100, 200)
	key := make([]byte, len(entries[0].key))
	value := make([]byte, len(entries[0].value))
	for _, e := range entries {
		copy(key, e.key)
		copy(value, e.value)
		if err := w.Add(key, e.seq, e.kind, value); err != nil {
			t.Fatalf("Add(%q): %v", e.key, err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}

	r := openTable(t, path)
	for _, e := range entries {
		assertFound(t, r, e)
	}
}

func TestRoundTripManyBlocks(t *testing.T) {
	entries := genEntries(5000)
	r := newTable(t, entries)

	if len(r.index) < 2 {
		t.Fatalf("index has %d blocks, want several", len(r.index))
	}
	// This covers the first and last entry of every block.
	for _, e := range entries {
		assertFound(t, r, e)
	}

	const latest = ^uint64(0)
	assertAbsent(t, r, "a", latest)        // before every key
	assertAbsent(t, r, "key00001", latest) // between two keys
	assertAbsent(t, r, "key0000", latest)  // prefix of a stored key
	assertAbsent(t, r, "key000000", latest)
	assertAbsent(t, r, "zzz", latest) // after every key

	// Every gap, including the gaps that fall between two blocks.
	for i := 1; i < 6000; i += 2 {
		assertAbsent(t, r, fmt.Sprintf("key%05d", i), latest)
	}
}

func TestVersionsSpanBlocks(t *testing.T) {
	const versions = 300
	valueFor := func(seq uint64) []byte {
		return []byte(fmt.Sprintf("version-%03d-%s", seq, bytes.Repeat([]byte("x"), 88)))
	}

	// "j" and "l" surround 300 versions of "k", newest first.
	entries := []entry{{key: []byte("j"), seq: 1000, kind: ikey.KindPut, value: []byte("j")}}
	for seq := uint64(versions); seq >= 1; seq-- {
		entries = append(entries, entry{key: []byte("k"), seq: seq, kind: ikey.KindPut, value: valueFor(seq)})
	}
	entries = append(entries, entry{key: []byte("l"), seq: 1001, kind: ikey.KindPut, value: []byte("l")})

	r := newTable(t, entries)
	if len(r.index) < 3 {
		t.Fatalf("index has %d blocks; the versions must span several", len(r.index))
	}

	for seq := uint64(1); seq <= versions; seq++ {
		value, _, ok, err := r.Get([]byte("k"), seq)
		if err != nil || !ok || !bytes.Equal(value, valueFor(seq)) {
			t.Fatalf("Get(k,%d) = %.20q, ok %v, err %v", seq, value, ok, err)
		}
	}
	// A snapshot newer than every version sees the newest one.
	value, _, ok, err := r.Get([]byte("k"), 5000)
	if err != nil || !ok || !bytes.Equal(value, valueFor(versions)) {
		t.Fatalf("Get(k,5000) = %.20q, ok %v, err %v", value, ok, err)
	}
	// A snapshot older than every version sees nothing, not the next key.
	assertAbsent(t, r, "k", 0)
}

func TestTombstoneAndSnapshot(t *testing.T) {
	r := newTable(t, []entry{
		{key: []byte("k"), seq: 5, kind: ikey.KindDelete},
		{key: []byte("k"), seq: 2, kind: ikey.KindPut, value: []byte("old")},
		{key: []byte("m"), seq: 3, kind: ikey.KindPut, value: []byte{}},
	})

	// A tombstone is a found entry, so the caller stops searching older tables.
	_, kind, ok, err := r.Get([]byte("k"), 10)
	if err != nil || !ok || kind != ikey.KindDelete {
		t.Fatalf("Get(k,10) = kind %v, ok %v, err %v; want KindDelete, true", kind, ok, err)
	}

	value, kind, ok, err := r.Get([]byte("k"), 4)
	if err != nil || !ok || kind != ikey.KindPut || string(value) != "old" {
		t.Fatalf("Get(k,4) = %q, kind %v, ok %v, err %v; want old", value, kind, ok, err)
	}

	assertAbsent(t, r, "k", 1)

	// An empty value is not a tombstone.
	value, kind, ok, err = r.Get([]byte("m"), 10)
	if err != nil || !ok || kind != ikey.KindPut || len(value) != 0 {
		t.Fatalf("Get(m,10) = %q, kind %v, ok %v, err %v; want empty Put", value, kind, ok, err)
	}
}

func TestLargeValue(t *testing.T) {
	big := make([]byte, 1<<20)
	for i := range big {
		big[i] = byte(i % 251)
	}
	entries := []entry{
		{key: []byte("a"), seq: 1, kind: ikey.KindPut, value: []byte("small")},
		{key: []byte("b"), seq: 2, kind: ikey.KindPut, value: big},
		{key: []byte("c"), seq: 3, kind: ikey.KindPut, value: []byte("small")},
	}
	r := newTable(t, entries)

	for _, e := range entries {
		assertFound(t, r, e)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	r := newTable(t, []entry{{key: []byte("a"), seq: 1, kind: ikey.KindPut, value: []byte("value")}})

	first, _, _, err := r.Get([]byte("a"), 1)
	if err != nil || len(first) == 0 {
		t.Fatalf("Get = %q, %v", first, err)
	}
	first[0] = 'X'

	second, _, _, err := r.Get([]byte("a"), 1)
	if err != nil || string(second) != "value" {
		t.Fatalf("Get after mutating an earlier result = %q, %v", second, err)
	}
}

func TestFooter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	// The largest seq is deliberately not on the last entry.
	writeTable(t, path, []entry{
		{key: []byte("a"), seq: 7, kind: ikey.KindPut, value: []byte("v")},
		{key: []byte("b"), seq: 42, kind: ikey.KindPut, value: []byte("v")},
		{key: []byte("c"), seq: 3, kind: ikey.KindDelete},
	})

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	footer := raw[len(raw)-testFooterSize:]
	field := func(i int) uint64 { return binary.LittleEndian.Uint64(footer[8*i:]) }
	indexOffset, indexSize := field(0), field(1)

	if got := indexOffset + indexSize; got != uint64(len(raw)-testFooterSize) {
		t.Errorf("index ends at %d, want it to end where the footer starts (%d)", got, len(raw)-testFooterSize)
	}
	filterOffset, filterSize := field(2), field(3)
	if filterSize == 0 || filterOffset+filterSize != indexOffset {
		t.Errorf("filter handle = (%d, %d), want a block ending where the index starts (%d)",
			filterOffset, filterSize, indexOffset)
	}
	if field(4) != 42 {
		t.Errorf("maxSeq field = %d, want 42", field(4))
	}
	if field(5) != testMagic {
		t.Errorf("magic = %#x, want %#x", field(5), testMagic)
	}
	if got, want := binary.LittleEndian.Uint32(footer[48:]), crc32.Checksum(footer[:48], crcTable); got != want {
		t.Errorf("footer crc = %#x, want %#x", got, want)
	}

	if r := openTable(t, path); r.MaxSeq() != 42 {
		t.Errorf("MaxSeq = %d, want 42", r.MaxSeq())
	}
}

func TestSingleByteFlipIsDetected(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.sst")
	entries := paddedEntries(12, 1000) // about three data blocks
	writeTable(t, good, entries)

	raw, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "damaged.sst")
	for i := range raw {
		damaged := bytes.Clone(raw)
		damaged[i] ^= 0xFF
		if err := os.WriteFile(path, damaged, 0o644); err != nil {
			t.Fatal(err)
		}

		r, err := Open(path)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("flipped byte %d: Open error = %v, want ErrCorrupt", i, err)
			}
			continue
		}

		detected := false
		for _, e := range entries {
			value, kind, ok, err := r.Get(e.key, e.seq)
			switch {
			case errors.Is(err, ErrCorrupt):
				detected = true
			case err != nil:
				t.Fatalf("flipped byte %d: Get(%q) error = %v, want ErrCorrupt", i, e.key, err)
			case !ok || kind != e.kind || !bytes.Equal(value, e.value):
				// The one outcome that must never happen: a silent wrong answer.
				t.Fatalf("flipped byte %d: Get(%q) returned wrong data without an error", i, e.key)
			}
		}
		r.Close()

		// Every byte is covered by some checksum, so something must notice.
		if !detected {
			t.Fatalf("flipped byte %d went unnoticed", i)
		}
	}
}

func TestTruncatedFile(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.sst")
	writeTable(t, good, paddedEntries(12, 1000))

	raw, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "cut.sst")
	for n := range len(raw) {
		if err := os.WriteFile(path, raw[:n], 0o644); err != nil {
			t.Fatal(err)
		}
		r, err := Open(path)
		if err == nil {
			r.Close()
			t.Fatalf("cut to %d of %d bytes: Open succeeded", n, len(raw))
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut to %d bytes: Open error = %v, want ErrCorrupt", n, err)
		}
	}
}

// makeFooter builds a footer with a CORRECT checksum around arbitrary fields.
func makeFooter(indexOffset, indexSize, magic uint64) []byte {
	var f []byte
	for _, v := range []uint64{indexOffset, indexSize, 0, 0, 1, magic} {
		f = binary.LittleEndian.AppendUint64(f, v)
	}
	return binary.LittleEndian.AppendUint32(f, crc32.Checksum(f, crcTable))
}

// allocatedBy returns the number of bytes allocated while fn runs.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestBadFooterRejected(t *testing.T) {
	const body = 100 // bytes in front of the footer
	maxU := ^uint64(0)

	tests := []struct {
		name                          string
		indexOffset, indexSize, magic uint64
	}{
		{"wrong magic", 0, body, testMagic + 1},
		{"table written without prefix compression", 0, body, 0x4C534D5353540001},
		{"huge index size", 0, 1 << 40, testMagic},
		{"index offset past the file", 1 << 40, 10, testMagic},
		{"offset plus size overflows", maxU - 10, 100, testMagic},
		{"index overlaps the footer", 50, 80, testMagic},
		{"index smaller than a checksum", 0, 2, testMagic},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "bad.sst")
			data := append(make([]byte, body), makeFooter(tt.indexOffset, tt.indexSize, tt.magic)...)
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}

			var openErr error
			alloc := allocatedBy(func() {
				var r *Reader
				if r, openErr = Open(path); openErr == nil {
					r.Close()
				}
			})

			if !errors.Is(openErr, ErrCorrupt) {
				t.Fatalf("Open error = %v, want ErrCorrupt", openErr)
			}
			if alloc > 1<<20 {
				t.Fatalf("Open allocated %d bytes for a corrupt handle", alloc)
			}
		})
	}
}

func TestBadIndexHandleRejected(t *testing.T) {
	handle := func(offset, size uint64) []byte {
		return binary.AppendUvarint(binary.AppendUvarint(nil, offset), size)
	}
	const dataSize = 100 // bytes in front of the index block

	tests := []struct {
		name  string
		value []byte // the encoded block handle stored in the index
	}{
		{"huge block size", handle(0, 1<<40)},
		{"block offset past the file", handle(1<<40, 10)},
		{"offset plus size overflows", handle(^uint64(0)-10, 100)},
		{"block smaller than a checksum", handle(0, 2)},
		{"truncated handle", []byte{0x80}},
		{"missing size", []byte{0}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A correctly checksummed index block holding a nonsense handle.
			var b blockBuilder
			b.add([]byte("z"), 1, ikey.KindPut, tt.value)
			index := b.finish()

			data := append(make([]byte, dataSize), index...)
			data = append(data, makeFooter(dataSize, uint64(len(index)), testMagic)...)
			path := filepath.Join(t.TempDir(), "bad.sst")
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}

			// Rejecting it in Open or in Get are both acceptable.
			var gotErr error
			alloc := allocatedBy(func() {
				r, err := Open(path)
				if err != nil {
					gotErr = err
					return
				}
				defer r.Close()
				_, _, _, gotErr = r.Get([]byte("a"), 10)
			})

			if !errors.Is(gotErr, ErrCorrupt) {
				t.Fatalf("error = %v, want ErrCorrupt", gotErr)
			}
			if alloc > 1<<20 {
				t.Fatalf("allocated %d bytes for a corrupt handle", alloc)
			}
		})
	}
}

func TestConcurrentGet(t *testing.T) {
	entries := genEntries(2000)
	r := newTable(t, entries)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 1))
			for range 500 {
				e := entries[rng.IntN(len(entries))]
				value, kind, ok, err := r.Get(e.key, e.seq)
				if err != nil || !ok || kind != e.kind || !bytes.Equal(value, e.value) {
					t.Errorf("Get(%q,%d) = %q, ok %v, err %v", e.key, e.seq, value, ok, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// End to end: a table of keys with long shared prefixes is much smaller than
// the same entries stored whole.
func TestTableSmallerWithSharedPrefixes(t *testing.T) {
	entries := prefixedEntries(5000)
	r := newTable(t, entries)
	old := oldEncodedSize(entries)
	// The index and filter add a little, so allow some room above the blocks.
	if size := int(r.FileSize()); size > old*8/10 {
		t.Fatalf("table is %d bytes, want at most %d (%d without compression)", size, old*8/10, old)
	}
	for _, i := range []int{0, 1, 15, 16, 17, 2500, 4999} {
		assertFound(t, r, entries[i])
	}
}
