package wal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"lsmstore/internal/ikey"
)

// makeEntries builds n entries with a mix of shapes: puts, deletes (no value),
// empty values, short and long values, and keys of varying length.
func makeEntries(n int) []Entry {
	entries := make([]Entry, 0, n)
	for i := 0; i < n; i++ {
		e := Entry{
			Seq:  uint64(i + 1),
			Kind: ikey.KindPut,
			Key:  []byte(strings.Repeat("k", i%17+1) + fmt.Sprint(i)),
		}
		switch {
		case i%7 == 3:
			e.Kind = ikey.KindDelete
		case i%5 == 0:
			e.Value = []byte{}
		case i%11 == 10:
			e.Value = bytes.Repeat([]byte("z"), 5000)
		default:
			e.Value = bytes.Repeat([]byte{byte('a' + i%26)}, i%40+1)
		}
		entries = append(entries, e)
	}
	return entries
}

// sameEntry compares entries by content; nil and empty slices are equal.
func sameEntry(a, b Entry) bool {
	return a.Seq == b.Seq && a.Kind == b.Kind &&
		bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
}

// writeWAL appends entries to a new WAL at path and closes it. It returns
// offsets, where offsets[i] is the file size after the first i entries
// (so offsets[0] == 0 and offsets[len(entries)] is the full file size).
func writeWAL(t *testing.T, path string, entries []Entry) []int64 {
	t.Helper()
	w, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	offsets := []int64{0}
	for _, e := range entries {
		if err := w.Append(e); err != nil {
			t.Fatalf("Append: %v", err)
		}
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		offsets = append(offsets, fi.Size())
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return offsets
}

// replayAll replays path and returns copies of every entry plus validBytes.
func replayAll(t *testing.T, path string) ([]Entry, int64) {
	t.Helper()
	var got []Entry
	validBytes, err := Replay(path, func(e Entry) error {
		got = append(got, Entry{
			Seq:   e.Seq,
			Kind:  e.Kind,
			Key:   bytes.Clone(e.Key),
			Value: bytes.Clone(e.Value),
		})
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return got, validBytes
}

func TestAppendReplayRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	entries := makeEntries(100)
	offsets := writeWAL(t, path, entries)

	got, validBytes := replayAll(t, path)

	if len(got) != len(entries) {
		t.Fatalf("replayed %d entries, want %d", len(got), len(entries))
	}
	for i := range entries {
		if !sameEntry(got[i], entries[i]) {
			t.Fatalf("entry %d: got %+v, want %+v", i, got[i], entries[i])
		}
	}
	if want := offsets[len(offsets)-1]; validBytes != want {
		t.Fatalf("validBytes = %d, want file size %d", validBytes, want)
	}
}

func TestReplayTruncatedAtEveryOffset(t *testing.T) {
	dir := t.TempDir()
	entries := makeEntries(20)
	offsets := writeWAL(t, filepath.Join(dir, "full.log"), entries)

	data, err := os.ReadFile(filepath.Join(dir, "full.log"))
	if err != nil {
		t.Fatal(err)
	}

	cutPath := filepath.Join(dir, "cut.log")
	for n := 0; n <= len(data); n++ {
		if err := os.WriteFile(cutPath, data[:n], 0o644); err != nil {
			t.Fatal(err)
		}
		got, validBytes := replayAll(t, cutPath)

		// The entries must be a prefix of the original sequence: exactly the
		// records that fit completely inside the first n bytes.
		want := 0
		for want+1 < len(offsets) && offsets[want+1] <= int64(n) {
			want++
		}
		if len(got) != want {
			t.Fatalf("cut at %d: replayed %d entries, want %d", n, len(got), want)
		}
		for i := range got {
			if !sameEntry(got[i], entries[i]) {
				t.Fatalf("cut at %d: entry %d differs from the original", n, i)
			}
		}
		if validBytes > int64(n) {
			t.Fatalf("cut at %d: validBytes %d exceeds the file size", n, validBytes)
		}
		if validBytes != offsets[want] {
			t.Fatalf("cut at %d: validBytes = %d, want %d (end of last valid record)",
				n, validBytes, offsets[want])
		}
	}
}

func TestReplayStopsOnCorruptCRC(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	entries := makeEntries(10)
	offsets := writeWAL(t, path, entries)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Record 5 starts at offsets[4]. Its header is 8 bytes (crc + length),
	// so offsets[4]+8 is the first payload byte. Flip it.
	data[offsets[4]+8] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	got, validBytes := replayAll(t, path)

	if len(got) != 4 {
		t.Fatalf("replayed %d entries, want 4 (stop at the corrupt record)", len(got))
	}
	for i := range got {
		if !sameEntry(got[i], entries[i]) {
			t.Fatalf("entry %d differs from the original", i)
		}
	}
	if validBytes != offsets[4] {
		t.Fatalf("validBytes = %d, want %d (end of record 4)", validBytes, offsets[4])
	}
}

func TestReplayHugeLength(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	entries := makeEntries(3)
	offsets := writeWAL(t, path, entries)

	// Append a bogus record: crc, a length of 0xFFFFFFFF, and a few payload bytes.
	bogus := make([]byte, 8, 16)
	binary.LittleEndian.PutUint32(bogus[4:8], 0xFFFFFFFF)
	bogus = append(bogus, 1, 2, 3, 4)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bogus); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, validBytes := replayAll(t, path)
	runtime.ReadMemStats(&after)

	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("Replay allocated %d bytes; a corrupt length must not drive allocation", alloc)
	}
	if len(got) != 3 {
		t.Fatalf("replayed %d entries, want the 3 valid ones", len(got))
	}
	if validBytes != offsets[3] {
		t.Fatalf("validBytes = %d, want %d", validBytes, offsets[3])
	}
}

func TestReplayMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "does-not-exist.log")
	called := false
	validBytes, err := Replay(path, func(Entry) error {
		called = true
		return nil
	})
	if err != nil || validBytes != 0 {
		t.Fatalf("Replay = %d, %v; want 0, nil", validBytes, err)
	}
	if called {
		t.Fatal("fn must not be called for a missing file")
	}
}

func TestSyncModes(t *testing.T) {
	modes := []struct {
		name string
		opts Options
	}{
		{"SyncAlways", Options{SyncAlways: true}},
		{"SyncInterval", Options{SyncInterval: 10 * time.Millisecond}},
		{"NoSync", Options{}},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal.log")
			w, err := Open(path, m.opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			entries := makeEntries(10)
			for _, e := range entries {
				if err := w.Append(e); err != nil {
					t.Fatalf("Append: %v", err)
				}
			}
			if err := w.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			// Give the background syncer a chance to tick at least once.
			time.Sleep(30 * time.Millisecond)

			if err := w.Close(); err != nil {
				t.Fatalf("first Close: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("second Close: %v", err)
			}

			got, _ := replayAll(t, path)
			if len(got) != len(entries) {
				t.Fatalf("replayed %d entries, want %d", len(got), len(entries))
			}
		})
	}
}

func TestConcurrentAppend(t *testing.T) {
	const goroutines, perGoroutine = 8, 200

	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// The key is derived from the seq, so each replayed record can be
	// verified on its own without knowing the interleaving order.
	keyFor := func(seq uint64) []byte {
		return []byte(fmt.Sprintf("g%d-i%d", (seq-1)/1000, (seq-1)%1000))
	}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				seq := uint64(g*1000 + i + 1)
				key := keyFor(seq)
				if err := w.Append(Entry{Seq: seq, Kind: ikey.KindPut, Key: key, Value: key}); err != nil {
					t.Errorf("Append: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, validBytes := replayAll(t, path)

	if len(got) != goroutines*perGoroutine {
		t.Fatalf("replayed %d entries, want %d", len(got), goroutines*perGoroutine)
	}
	seen := make(map[uint64]bool, len(got))
	for _, e := range got {
		if seen[e.Seq] {
			t.Fatalf("seq %d appears twice", e.Seq)
		}
		seen[e.Seq] = true
		if want := keyFor(e.Seq); !bytes.Equal(e.Key, want) || !bytes.Equal(e.Value, want) {
			t.Fatalf("seq %d: record is corrupted: key %q, value %q", e.Seq, e.Key, e.Value)
		}
	}

	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if validBytes != fi.Size() {
		t.Fatalf("validBytes = %d, want file size %d", validBytes, fi.Size())
	}
}
