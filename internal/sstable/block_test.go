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

func TestBlockMalformedContents(t *testing.T) {
	// seal appends a correct checksum, so only the entry decoding can notice
	// that the contents are garbage.
	seal := func(contents []byte) []byte {
		sum := crc32.Checksum(contents, crc32.MakeTable(crc32.Castagnoli))
		return binary.LittleEndian.AppendUint32(bytes.Clone(contents), sum)
	}
	put := byte(ikey.KindPut)
	hugeUvarint := binary.AppendUvarint(nil, ^uint64(0))

	// Layout: kind | seq | key length | key | value length | value
	tests := []struct {
		name     string
		contents []byte
	}{
		{"unknown kind", []byte{7, 1, 1, 'a', 0}},
		{"kind only", []byte{put}},
		{"truncated seq", []byte{put, 0x80}},
		{"missing key length", []byte{put, 1}},
		{"key length exceeds block", []byte{put, 1, 100, 'a'}},
		{"huge key length", append([]byte{put, 1}, hugeUvarint...)},
		{"missing value length", []byte{put, 1, 1, 'a'}},
		{"value length exceeds block", []byte{put, 1, 1, 'a', 50, 'x'}},
		{"huge value length", append([]byte{put, 1, 1, 'a'}, hugeUvarint...)},
		{"garbage after a valid entry", []byte{put, 5, 1, 'a', 0, put}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blk := mustParse(t, seal(tt.contents))
			// Seek past everything so the whole block has to be decoded.
			if _, _, err := blk.seek([]byte("zzz"), 0); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("seek error = %v, want ErrCorrupt", err)
			}
		})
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
	// size counts the contents only; finish adds the 4-byte checksum.
	if got := len(b.finish()); got != last+4 {
		t.Fatalf("finished block is %d bytes, want %d", got, last+4)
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
