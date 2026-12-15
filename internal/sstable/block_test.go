package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"testing"

	"lsmstore/internal/ikey"
)

// sampleEntries returns 50 entries already sorted by ikey.Compare:
// 25 keys with two versions each (newest first), mixing puts, deletes
// and empty values.
func sampleEntries() []entry {
	var entries []entry
	for i := 0; i < 25; i++ {
		key := []byte(fmt.Sprintf("key%03d", i))

		newer := entry{key: key, seq: uint64(2*i + 2), kind: ikey.KindPut, value: []byte(fmt.Sprintf("new-%d", i))}
		if i%5 == 0 {
			newer.kind, newer.value = ikey.KindDelete, nil
		}
		older := entry{key: key, seq: uint64(2*i + 1), kind: ikey.KindPut, value: []byte(fmt.Sprintf("old-%d", i))}
		if i%7 == 0 {
			older.value = []byte{}
		}
		entries = append(entries, newer, older)
	}
	return entries
}

// buildBlock encodes entries into a finished block.
func buildBlock(entries []entry) []byte {
	var b blockBuilder
	for _, e := range entries {
		b.add(e.key, e.seq, e.kind, e.value)
	}
	return bytes.Clone(b.finish())
}

// mustParse parses raw and fails the test on error.
func mustParse(t *testing.T, raw []byte) block {
	t.Helper()
	blk, err := parseBlock(raw)
	if err != nil {
		t.Fatalf("parseBlock: %v", err)
	}
	return blk
}

// sameEntry compares entries by content; nil and empty slices are equal.
func sameEntry(a, b entry) bool {
	return a.seq == b.seq && a.kind == b.kind &&
		bytes.Equal(a.key, b.key) && bytes.Equal(a.value, b.value)
}

func TestBlockRoundTrip(t *testing.T) {
	entries := sampleEntries()
	blk := mustParse(t, buildBlock(entries))

	// Seeking to the exact (key, seq) of each entry must return that entry.
	for i, want := range entries {
		got, ok, err := blk.seek(want.key, want.seq)
		if err != nil || !ok {
			t.Fatalf("entry %d: seek = ok %v, err %v", i, ok, err)
		}
		if !sameEntry(got, want) {
			t.Fatalf("entry %d: got %+v, want %+v", i, got, want)
		}
	}
}

func TestBlockSeek(t *testing.T) {
	blk := mustParse(t, buildBlock([]entry{
		{key: []byte("b"), seq: 5, kind: ikey.KindPut, value: []byte("b5")},
		{key: []byte("b"), seq: 3, kind: ikey.KindPut, value: []byte("b3")},
		{key: []byte("d"), seq: 7, kind: ikey.KindPut, value: []byte("d7")},
	}))

	tests := []struct {
		name      string
		key       string
		seq       uint64
		wantValue string // empty means no entry is expected
	}{
		{"before the first key", "a", 100, "b5"},
		{"exact match", "b", 5, "b5"},
		{"snapshot newer than every version", "b", 100, "b5"},
		{"snapshot between two versions", "b", 4, "b3"},
		{"snapshot older than every version moves to the next key", "b", 2, "d7"},
		{"between two keys", "c", 100, "d7"},
		{"prefix of nothing, longer than a stored key", "bb", 100, "d7"},
		{"past the last version of the last key", "d", 6, ""},
		{"after the last key", "e", 100, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok, err := blk.seek([]byte(tt.key), tt.seq)
			if err != nil {
				t.Fatalf("seek: %v", err)
			}
			if tt.wantValue == "" {
				if ok {
					t.Fatalf("seek(%q,%d) = %+v, want no entry", tt.key, tt.seq, got)
				}
				return
			}
			if !ok || string(got.value) != tt.wantValue {
				t.Fatalf("seek(%q,%d) = %q, ok %v; want %q", tt.key, tt.seq, got.value, ok, tt.wantValue)
			}
		})
	}

	t.Run("empty block", func(t *testing.T) {
		empty := mustParse(t, buildBlock(nil))
		if _, ok, err := empty.seek([]byte("a"), 1); ok || err != nil {
			t.Fatalf("seek on empty block = ok %v, err %v; want false, nil", ok, err)
		}
	})
}

func TestBlockChecksumDetectsAnyFlip(t *testing.T) {
	raw := buildBlock(sampleEntries())

	for i := range raw {
		damaged := bytes.Clone(raw)
		damaged[i] ^= 0xFF
		if _, err := parseBlock(damaged); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flipped byte %d: parseBlock error = %v, want ErrCorrupt", i, err)
		}
	}
}

func TestBlockTooShort(t *testing.T) {
	// Anything shorter than the 4-byte checksum trailer cannot be a block.
	for n := 0; n < 4; n++ {
		if _, err := parseBlock(make([]byte, n)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("parseBlock of %d bytes: error = %v, want ErrCorrupt", n, err)
		}
	}
}

// sealBlock builds a block from raw entry bytes and a restart list, with a
// correct checksum, so only the decoding can notice that the contents are
// garbage.
func sealBlock(entries []byte, restarts ...uint32) []byte {
	b := bytes.Clone(entries)
	for _, r := range restarts {
		b = binary.LittleEndian.AppendUint32(b, r)
	}
	return withChecksum(binary.LittleEndian.AppendUint32(b, uint32(len(restarts))))
}

// withChecksum appends the checksum of contents.
func withChecksum(contents []byte) []byte {
	return binary.LittleEndian.AppendUint32(bytes.Clone(contents), crc32.Checksum(contents, crcTable))
}

func TestBlockMalformedContents(t *testing.T) {
	put := byte(ikey.KindPut)
	hugeUvarint := binary.AppendUvarint(nil, ^uint64(0))

	// Layout: kind | seq | shared | unshared | key delta | value length | value
	tests := []struct {
		name    string
		entries []byte
	}{
		{"unknown kind", []byte{7, 1, 0, 1, 'a', 0}},
		{"kind only", []byte{put}},
		{"truncated seq", []byte{put, 0x80}},
		{"missing shared length", []byte{put, 1}},
		{"first entry shares a prefix", []byte{put, 1, 1, 1, 'a', 0}},
		{"shared exceeds the previous key", []byte{put, 2, 0, 1, 'a', 0, put, 1, 5, 1, 'b', 0}},
		{"missing key length", []byte{put, 1, 0}},
		{"key length exceeds block", []byte{put, 1, 0, 100, 'a'}},
		{"huge key length", append([]byte{put, 1, 0}, hugeUvarint...)},
		{"missing value length", []byte{put, 1, 0, 1, 'a'}},
		{"value length exceeds block", []byte{put, 1, 0, 1, 'a', 50, 'x'}},
		{"huge value length", append([]byte{put, 1, 0, 1, 'a'}, hugeUvarint...)},
		{"huge shared length", append([]byte{put, 1}, append(hugeUvarint, 1, 'a', 0)...)},
		{"garbage after a valid entry", []byte{put, 5, 0, 1, 'a', 0, put}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blk := mustParse(t, sealBlock(tt.entries, 0))
			// Seek past everything so the whole block has to be decoded.
			if _, _, err := blk.seek([]byte("zzz"), 0); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("seek error = %v, want ErrCorrupt", err)
			}
		})
	}
}

// The restart list after the entries is as untrusted as the entries.
func TestBlockMalformedRestarts(t *testing.T) {
	put := byte(ikey.KindPut)
	one := []byte{put, 1, 0, 1, 'a', 0}                   // key "a", 6 bytes
	two := append(bytes.Clone(one), put, 0, 1, 1, 'b', 0) // key "ab": shares 1 byte

	tests := []struct {
		name string
		raw  []byte
	}{
		{"no restart count", withChecksum(one[:3])},
		{"restart count larger than the block", withChecksum(binary.LittleEndian.AppendUint32(bytes.Clone(one), 1000))},
		{"entries without restarts", sealBlock(one)},
		{"restarts without entries", sealBlock(nil, 0)},
		{"first restart is not zero", sealBlock(one, 1)},
		{"restart past the entries", sealBlock(one, 0, 99)},
		{"restart at the end of the entries", sealBlock(one, 0, 6)},
		{"restarts repeat", sealBlock(two, 0, 0)},
		{"restarts descend", sealBlock(two, 0, 6, 3)},
		{"restart on an entry that shares a prefix", sealBlock(two, 0, 6)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blk := mustParse(t, tt.raw)
			if _, _, err := blk.seek([]byte("zzz"), 0); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("seek error = %v, want ErrCorrupt", err)
			}
		})
	}
}

// prefixedEntries returns n entries whose keys share a long prefix, as the keys
// of a real workload do.
func prefixedEntries(n int) []entry {
	entries := make([]entry, n)
	for i := range entries {
		entries[i] = entry{
			key:   []byte(fmt.Sprintf("user:session:%06d", i)),
			seq:   uint64(i%100 + 1),
			kind:  ikey.KindPut,
			value: []byte(fmt.Sprintf("val%05d", i)),
		}
	}
	return entries
}

// oldEncodedSize is what the entries took before prefix compression: every
// entry carried its whole key.
func oldEncodedSize(entries []entry) int {
	size := checksumSize
	for _, e := range entries {
		size += 1 + len(binary.AppendUvarint(nil, e.seq))
		size += len(binary.AppendUvarint(nil, uint64(len(e.key)))) + len(e.key)
		size += len(binary.AppendUvarint(nil, uint64(len(e.value)))) + len(e.value)
	}
	return size
}

func TestPrefixCompressionShrinksBlocks(t *testing.T) {
	entries := prefixedEntries(100)
	got, old := len(buildBlock(entries)), oldEncodedSize(entries)
	// Keys are 19 bytes and differ in the last digits, so well over a quarter
	// of the block must disappear.
	if got > old*3/4 {
		t.Fatalf("block is %d bytes, want at most %d (%d without compression)", got, old*3/4, old)
	}
}

func TestBlockRestartPoints(t *testing.T) {
	const n = 100
	entries := prefixedEntries(n)
	raw := buildBlock(entries)

	count := int(binary.LittleEndian.Uint32(raw[len(raw)-8:]))
	if want := (n + restartInterval - 1) / restartInterval; count != want {
		t.Fatalf("%d restarts, want %d for %d entries", count, want, n)
	}
	trailer := raw[len(raw)-8-4*count : len(raw)-8]
	previous := -1
	for i := 0; i < count; i++ {
		off := int(binary.LittleEndian.Uint32(trailer[4*i:]))
		if i == 0 && off != 0 {
			t.Fatalf("first restart at %d, want 0", off)
		}
		if off <= previous {
			t.Fatalf("restart %d at %d does not follow %d", i, off, previous)
		}
		previous = off
		// kind | seq (one byte, below 128) | shared: a restart shares nothing.
		if shared := raw[off+2]; shared != 0 {
			t.Fatalf("entry at restart %d shares %d bytes", i, shared)
		}
	}
}

// Seeking through the restart list must give the answer of a plain scan, for
// every target, including those before, between and after the stored entries.
func TestBlockSeekMatchesLinearScan(t *testing.T) {
	var entries []entry
	for k := 0; k < 60; k++ {
		key := []byte(fmt.Sprintf("user:%04d", 3*k))
		for v := 3; v >= 1; v-- { // newest first
			if (k+v)%4 == 0 {
				continue
			}
			entries = append(entries, entry{key: key, seq: uint64(10 * v), kind: ikey.KindPut, value: []byte{byte(k), byte(v)}})
		}
	}
	blk := mustParse(t, buildBlock(entries))

	targets := [][]byte{nil, []byte("a"), []byte("user"), []byte("user:"), []byte("zzz")}
	for k := 0; k < 190; k++ {
		targets = append(targets, []byte(fmt.Sprintf("user:%04d", k)), []byte(fmt.Sprintf("user:%04dx", k)))
	}
	for _, key := range targets {
		for _, seq := range []uint64{0, 5, 10, 15, 20, 25, 30, 31, ^uint64(0)} {
			var want *entry
			for i := range entries {
				if ikey.Compare(entries[i].key, entries[i].seq, key, seq) >= 0 {
					want = &entries[i]
					break
				}
			}
			got, ok, err := blk.seek(key, seq)
			if err != nil {
				t.Fatalf("seek(%q,%d): %v", key, seq, err)
			}
			if (want != nil) != ok || (ok && !sameEntry(got, *want)) {
				t.Fatalf("seek(%q,%d) = %+v, ok %v; want %+v", key, seq, got, ok, want)
			}
		}
	}
}

func TestBuilderSizeAndReset(t *testing.T) {
	var b blockBuilder
	if !b.empty() || b.size() != 0 {
		t.Fatalf("new builder: empty = %v, size = %d", b.empty(), b.size())
	}

	last := 0
	for i := 1; i <= 5; i++ {
		b.add([]byte(fmt.Sprintf("k%d", i)), uint64(i), ikey.KindPut, []byte("value"))
		if b.size() <= last {
			t.Fatalf("size did not grow after add #%d: %d -> %d", i, last, b.size())
		}
		last = b.size()
	}
	if b.empty() {
		t.Fatal("builder with entries must not be empty")
	}
	// size counts the entries only; finish adds the restart list (one restart
	// for five entries, plus the count) and the 4-byte checksum.
	if got, want := len(b.finish()), last+4+4+4; got != want {
		t.Fatalf("finished block is %d bytes, want %d", got, want)
	}

	b.reset()
	if !b.empty() || b.size() != 0 {
		t.Fatalf("after reset: empty = %v, size = %d", b.empty(), b.size())
	}

	// A reset builder must produce a clean block with only the new entry.
	b.add([]byte("z"), 9, ikey.KindPut, []byte("only"))
	got, ok, err := mustParse(t, b.finish()).seek([]byte("a"), 100)
	if err != nil || !ok || string(got.key) != "z" {
		t.Fatalf("first entry after reset = %+v, ok %v, err %v", got, ok, err)
	}
}
