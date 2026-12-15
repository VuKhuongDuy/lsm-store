package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"lsmstore/internal/ikey"
)

// FuzzParseBlock feeds arbitrary bytes to the block code. Nothing may panic,
// and every failure must be reported as ErrCorrupt.
//
// Each input is used twice. As given, it is almost never a valid block, so it
// exercises the checksum check. With a correct checksum appended it always
// passes that check, which gets the garbage into the entry decoder.
func FuzzParseBlock(f *testing.F) {
	valid := buildBlock(sampleEntries())
	contents := valid[:len(valid)-checksumSize]

	f.Add(valid, []byte("key005"), uint64(7))
	f.Add(contents, []byte("key005"), uint64(7)) // valid entries, no checksum yet
	f.Add(contents[:len(contents)/2], []byte("key010"), uint64(1))
	f.Add([]byte{}, []byte("a"), uint64(0))
	f.Add([]byte{1, 1, 1, 'a', 0}, []byte("a"), ^uint64(0))
	flipped := bytes.Clone(contents)
	flipped[len(flipped)/2] ^= 0xFF
	f.Add(flipped, []byte("key012"), uint64(100))

	f.Fuzz(func(t *testing.T, data, key []byte, seq uint64) {
		// 1. The input as it is.
		if blk, err := parseBlock(data); err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("parseBlock error = %v, want ErrCorrupt", err)
			}
		} else {
			checkSeek(t, blk, key, seq)
		}

		// 2. The input with a valid checksum: parseBlock must accept it.
		sealed := binary.LittleEndian.AppendUint32(bytes.Clone(data), crc32.Checksum(data, crcTable))
		blk, err := parseBlock(sealed)
		if err != nil {
			t.Fatalf("parseBlock rejected a block with a correct checksum: %v", err)
		}
		checkSeek(t, blk, key, seq)
	})
}

// checkAgainstScan compares seek, which jumps through the restart list, with a
// plain scan from the first entry. They can only be compared when the block is
// well formed: every entry decodes, they are sorted, and each restart sits on
// the start of an entry that stores its key whole. Otherwise there is no right
// answer, and only the checks in checkSeek apply.
func checkAgainstScan(t *testing.T, blk block, key []byte, seq uint64) {
	t.Helper()
	l, err := blk.layout()
	if err != nil {
		return
	}
	var all []entry
	starts := map[int]bool{}
	r := entryReader{rest: l.entries, keep: true}
	for len(r.rest) > 0 {
		starts[len(l.entries)-len(r.rest)] = true
		e, err := r.next()
		if err != nil {
			return
		}
		if n := len(all); n > 0 && ikey.Compare(all[n-1].key, all[n-1].seq, e.key, e.seq) >= 0 {
			return // not sorted
		}
		all = append(all, e)
	}
	for i := 0; i < l.count(); i++ {
		if !starts[int(l.restart(i))] {
			return // a restart in the middle of an entry
		}
	}

	var want *entry
	for i := range all {
		if ikey.Compare(all[i].key, all[i].seq, key, seq) >= 0 {
			want = &all[i]
			break
		}
	}
	got, ok, err := blk.seek(key, seq)
	if err != nil {
		// A restart whose entry shares a prefix is rejected by the search but
		// is invisible to the scan, so an error is acceptable there.
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("seek error = %v, want ErrCorrupt", err)
		}
		return
	}
	if (want != nil) != ok || (ok && !sameEntry(got, *want)) {
		t.Fatalf("seek(%q,%d) = %+v, ok %v; a scan finds %+v", key, seq, got, ok, want)
	}
}

// checkSeek runs seek and checks what it may and may not return.
func checkSeek(t *testing.T, blk block, key []byte, seq uint64) {
	t.Helper()
	checkAgainstScan(t, blk, key, seq)
	e, ok, err := blk.seek(key, seq)
	if err != nil {
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("seek error = %v, want ErrCorrupt", err)
		}
		return
	}
	// An entry that is returned must really not sort before the target.
	if ok && ikey.Compare(e.key, e.seq, key, seq) < 0 {
		t.Fatalf("seek returned %q/%d, which sorts before %q/%d", e.key, e.seq, key, seq)
	}
}

// FuzzOpen treats arbitrary bytes as a table file. Open must either succeed or
// fail with ErrCorrupt, and a table that opens must be safe to read.
func FuzzOpen(f *testing.F) {
	dir := f.TempDir()
	seedPath := filepath.Join(dir, "seed.sst")

	// seedFile builds a valid table and returns its bytes.
	seedFile := func(entries []entry) []byte {
		w, err := NewWriter(seedPath)
		if err != nil {
			f.Fatal(err)
		}
		for _, e := range entries {
			if err := w.Add(e.key, e.seq, e.kind, e.value); err != nil {
				f.Fatal(err)
			}
		}
		if err := w.Finish(); err != nil {
			f.Fatal(err)
		}
		data, err := os.ReadFile(seedPath)
		if err != nil {
			f.Fatal(err)
		}
		return data
	}

	small := seedFile(genEntries(30))         // one data block
	multi := seedFile(paddedEntries(6, 1200)) // several data blocks

	f.Add(small, []byte("key00004"))
	f.Add(multi, []byte("key003"))
	f.Add(small[:len(small)/2], []byte("key00004")) // cut in the middle
	f.Add(small[:testFooterSize], []byte("a"))      // footer only
	f.Add([]byte{}, []byte("a"))
	f.Add(make([]byte, testFooterSize), []byte("a")) // zeros: right size, wrong content
	flipped := bytes.Clone(multi)
	flipped[len(flipped)/3] ^= 0xFF
	f.Add(flipped, []byte("key003"))

	path := filepath.Join(dir, "fuzz.sst")

	// check opens content as a table file and reads from it.
	check := func(t *testing.T, content, key []byte) {
		t.Helper()
		if err := os.WriteFile(path, content, 0o644); err != nil {
			t.Fatal(err)
		}
		r, err := Open(path)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Open error = %v, want ErrCorrupt", err)
			}
			return
		}
		defer r.Close()

		// The index is trusted once Open accepts it, but the data blocks are
		// not: reading them may fail, and must fail cleanly.
		for _, snapshot := range []uint64{0, 1, 1 << 40, ^uint64(0)} {
			for _, k := range [][]byte{key, []byte("key00004"), []byte("key003")} {
				if _, _, _, err := r.Get(k, snapshot); err != nil && !errors.Is(err, ErrCorrupt) {
					t.Fatalf("Get(%q, %d) error = %v, want nil or ErrCorrupt", k, snapshot, err)
				}
			}
		}

		it := r.NewIterator()
		for it.Seek(key, ^uint64(0)); it.Valid(); it.Next() {
		}
		if err := it.Err(); err != nil && !errors.Is(err, ErrCorrupt) {
			t.Fatalf("iteration error = %v, want nil or ErrCorrupt", err)
		}
	}

	f.Fuzz(func(t *testing.T, data, key []byte) {
		check(t, data, key)

		// A damaged footer is normally rejected by its checksum, which the
		// fuzzer cannot forge, so the checks behind it would never run. Fix the
		// checksum so that the damaged fields themselves are put to the test.
		if len(data) >= testFooterSize {
			resealed := bytes.Clone(data)
			footer := resealed[len(resealed)-testFooterSize:]
			body := footer[:testFooterSize-checksumSize]
			binary.LittleEndian.PutUint32(footer[len(body):], crc32.Checksum(body, crcTable))
			check(t, resealed, key)
		}
	})
}

// FuzzParseFilter: any bytes either fail with ErrCorrupt or are safe to query.
func FuzzParseFilter(f *testing.F) {
	f.Add(buildFilter([]uint64{keyHash([]byte("a"))}), []byte("a"))
	f.Add([]byte{0, 30}, []byte{})
	f.Fuzz(func(t *testing.T, contents, key []byte) {
		filter, err := parseFilter(contents)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("parseFilter error = %v, want ErrCorrupt", err)
			}
			return
		}
		filter.mayContain(key)
	})
}
