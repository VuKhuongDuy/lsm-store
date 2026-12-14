package manifest

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// frame wraps a payload in a record. The layout is spelled out here,
// independently of the implementation, so that an accidental change of the
// on-disk format fails a test:
//
//	length (4) | crc32c of length (4) | crc32c of payload (4) | payload
func frame(payload []byte) []byte {
	table := crc32.MakeTable(crc32.Castagnoli)
	rec := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(rec, table))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(payload, table))
	return append(rec, payload...)
}

func writeManifest(t *testing.T, dir string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, FileName), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func readManifest(t *testing.T, dir string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func mustCreate(t *testing.T, dir string, st State) *Writer {
	t.Helper()
	w, err := Create(dir, st)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

func mustAppend(t *testing.T, w *Writer, e Edit) {
	t.Helper()
	if err := w.Append(e); err != nil {
		t.Fatalf("Append(%+v): %v", e, err)
	}
}

// assertState checks a state. A nil and an empty table list are the same.
func assertState(t *testing.T, got, want State, ctx string) {
	t.Helper()
	if !slices.Equal(got.Tables, want.Tables) || got.LogNum != want.LogNum || got.LastSeq != want.LastSeq {
		t.Fatalf("%s: state = %+v, want %+v", ctx, got, want)
	}
}

// assertLoads checks that the manifest in dir loads as want.
func assertLoads(t *testing.T, dir string, want State, ctx string) {
	t.Helper()
	st, exists, err := Load(dir)
	if err != nil || !exists {
		t.Fatalf("%s: Load = exists %v, err %v", ctx, exists, err)
	}
	assertState(t, st, want, ctx)
}

func TestLoadMissing(t *testing.T) {
	dir := t.TempDir()
	// A leftover temporary file is not a manifest.
	if err := os.WriteFile(filepath.Join(dir, FileName+".tmp"), []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}

	st, exists, err := Load(dir)
	if err != nil || exists {
		t.Fatalf("Load of a directory without a manifest = exists %v, err %v", exists, err)
	}
	assertState(t, st, State{}, "missing")
}

func TestCreateLoadRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		st   State
	}{
		{"empty", State{}},
		{"typical", State{Tables: []Table{{Num: 2}, {Num: 4, Level: 1}}, LogNum: 5, LastSeq: 900}},
		{"large numbers", State{Tables: []Table{{Num: 1 << 60, Level: 255}}, LogNum: 1<<60 + 1, LastSeq: ^uint64(0)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			mustCreate(t, dir, tt.st)
			assertLoads(t, dir, tt.st, "after Create")
		})
	}
}

// The reader is pinned to the format with a file built by hand.
func TestLoadHandBuiltFile(t *testing.T) {
	dir := t.TempDir()
	// add table 2 at level 0 (tag 1); logNum 3 (tag 3); lastSeq 100 (tag 4)
	first := frame([]byte{1, 2, 0, 3, 3, 4, 100})
	// remove table 2 (tag 2); add table 7 at level 1
	second := frame([]byte{2, 2, 1, 7, 1})
	writeManifest(t, dir, append(first, second...))

	assertLoads(t, dir, State{Tables: []Table{{Num: 7, Level: 1}}, LogNum: 3, LastSeq: 100}, "hand built")
}

func TestAppendAppliesEdits(t *testing.T) {
	dir := t.TempDir()
	w := mustCreate(t, dir, State{})

	// Each step is checked through Load: Append must be on disk when it returns.
	mustAppend(t, w, Edit{Add: []Table{{Num: 4}}, LogNum: 5, LastSeq: 500})
	assertLoads(t, dir, State{Tables: []Table{{Num: 4}}, LogNum: 5, LastSeq: 500}, "first add")

	mustAppend(t, w, Edit{Add: []Table{{Num: 2}}, LogNum: 6, LastSeq: 900})
	assertLoads(t, dir, State{Tables: []Table{{Num: 2}, {Num: 4}}, LogNum: 6, LastSeq: 900}, "tables stay sorted")

	// A compaction: two tables replaced by one. Zero means "unchanged".
	mustAppend(t, w, Edit{Remove: []uint64{2, 4}, Add: []Table{{Num: 7, Level: 1}}})
	assertLoads(t, dir, State{Tables: []Table{{Num: 7, Level: 1}}, LogNum: 6, LastSeq: 900}, "replace")

	// Moving a table to another level: removed and added in one edit.
	mustAppend(t, w, Edit{Remove: []uint64{7}, Add: []Table{{Num: 7, Level: 2}}})
	assertLoads(t, dir, State{Tables: []Table{{Num: 7, Level: 2}}, LogNum: 6, LastSeq: 900}, "move")

	// The counters never go backwards.
	mustAppend(t, w, Edit{LogNum: 1, LastSeq: 10})
	assertLoads(t, dir, State{Tables: []Table{{Num: 7, Level: 2}}, LogNum: 6, LastSeq: 900}, "no going back")
}

func TestApplyRejectsImpossibleEdit(t *testing.T) {
	base := func() State {
		return State{Tables: []Table{{Num: 2}, {Num: 4}}, LogNum: 5, LastSeq: 100}
	}
	tests := []struct {
		name string
		edit Edit
	}{
		{"remove an absent table", Edit{Remove: []uint64{9}}},
		{"add a present table", Edit{Add: []Table{{Num: 4}}}},
		{"add the same table twice", Edit{Add: []Table{{Num: 8}, {Num: 8}}}},
		// The first half is fine; nothing of the edit may be applied.
		{"half valid", Edit{Remove: []uint64{2}, Add: []Table{{Num: 4}}, LastSeq: 999}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := base()
			if err := st.Apply(tt.edit); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Apply = %v, want ErrCorrupt", err)
			}
			assertState(t, st, base(), "a rejected edit must change nothing")
		})
	}
}

// Writing an impossible edit would make the manifest unreadable, and with it
// the whole database. A bug in the caller must not get that far.
func TestAppendRejectsImpossibleEdit(t *testing.T) {
	dir := t.TempDir()
	want := State{Tables: []Table{{Num: 2}}}
	w := mustCreate(t, dir, want)
	before := readManifest(t, dir)

	if err := w.Append(Edit{Remove: []uint64{9}}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Append = %v, want ErrCorrupt", err)
	}
	if !bytes.Equal(before, readManifest(t, dir)) {
		t.Fatal("a rejected edit was written to the file")
	}

	// Nothing was written, so the writer is still good.
	mustAppend(t, w, Edit{Add: []Table{{Num: 3}}})
	assertLoads(t, dir, State{Tables: []Table{{Num: 2}, {Num: 3}}}, "after a rejected edit")
}

func TestAppendAfterClose(t *testing.T) {
	w := mustCreate(t, t.TempDir(), State{})
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Append(Edit{LogNum: 2}); err == nil {
		t.Fatal("Append after Close succeeded")
	}
}

func TestCreateReplacesAtomically(t *testing.T) {
	dir := t.TempDir()
	mustCreate(t, dir, State{Tables: []Table{{Num: 1}}}).Close()

	tmp := filepath.Join(dir, FileName+".tmp")
	if err := os.WriteFile(tmp, []byte("half-written snapshot"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, dir, State{Tables: []Table{{Num: 2}}}).Close()

	assertLoads(t, dir, State{Tables: []Table{{Num: 2}}}, "replaced")
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the temporary file is still there: %v", err)
	}

	// A Create that fails must leave the old manifest alone.
	if err := os.Mkdir(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if w, err := Create(dir, State{Tables: []Table{{Num: 3}}}); err == nil {
		w.Close()
		t.Fatal("Create succeeded although the temporary file could not be written")
	}
	assertLoads(t, dir, State{Tables: []Table{{Num: 2}}}, "after a failed Create")
}

// threeRecords returns a manifest of three records, the offset at which each
// record ends, and the state after each of them.
func threeRecords(t *testing.T) (data []byte, ends []int, states []State) {
	t.Helper()
	dir := t.TempDir()
	w := mustCreate(t, dir, State{Tables: []Table{{Num: 2}}, LogNum: 3, LastSeq: 100})
	record := func() {
		st, _, err := Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		ends = append(ends, len(readManifest(t, dir)))
		states = append(states, st)
	}
	record()
	mustAppend(t, w, Edit{Add: []Table{{Num: 4}}, LogNum: 5, LastSeq: 200})
	record()
	mustAppend(t, w, Edit{Remove: []uint64{2, 4}, Add: []Table{{Num: 7, Level: 1}}})
	record()
	return readManifest(t, dir), ends, states
}

// A crash during Append leaves part of the last record. Everything before it
// must still load.
func TestTruncatedAtEveryOffset(t *testing.T) {
	data, ends, states := threeRecords(t)
	dir := t.TempDir()

	for n := 0; n <= len(data); n++ {
		writeManifest(t, dir, data[:n])

		complete := 0
		for _, end := range ends {
			if end <= n {
				complete++
			}
		}
		st, _, err := Load(dir)
		// The first record is written through a rename, so it is never partial:
		// a file without it is damaged, not torn. Accepting it as "no tables"
		// would get every table deleted.
		if complete == 0 {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("cut at %d: Load = %+v, %v; want ErrCorrupt", n, st, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("cut at %d: Load: %v", n, err)
		}
		assertState(t, st, states[complete-1], "cut at some offset")
	}
}

// Damage anywhere must be reported, except that damage to the last record may
// look like an unfinished write. It must never produce a state that did not
// exist, and never silently drop a record that has another one after it.
func TestFlippedByte(t *testing.T) {
	data, ends, states := threeRecords(t)
	dir := t.TempDir()
	lastStart := ends[len(ends)-2]

	for i := range data {
		damaged := bytes.Clone(data)
		damaged[i] ^= 0xFF
		writeManifest(t, dir, damaged)

		st, _, err := Load(dir)
		switch {
		case errors.Is(err, ErrCorrupt):
		case err != nil:
			t.Fatalf("byte %d: Load error = %v, want ErrCorrupt", i, err)
		case i < lastStart:
			t.Fatalf("byte %d, before the last record: Load = %+v, want ErrCorrupt", i, st)
		default:
			assertState(t, st, states[len(states)-2], "damaged last record")
		}
	}
}

// Some file systems can leave zeros where an unfinished append was.
func TestZeroFilledTail(t *testing.T) {
	data, _, states := threeRecords(t)
	dir := t.TempDir()

	writeManifest(t, dir, append(bytes.Clone(data), make([]byte, 100)...))
	assertLoads(t, dir, states[len(states)-1], "zero tail")

	writeManifest(t, dir, make([]byte, 100))
	if _, _, err := Load(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load of a file of zeros = %v, want ErrCorrupt", err)
	}
}

// A last record that declares far more bytes than the file holds is unfinished.
// Load must not try to allocate that much.
func TestHugeLength(t *testing.T) {
	table := crc32.MakeTable(crc32.Castagnoli)
	huge := binary.LittleEndian.AppendUint32(nil, ^uint32(0))
	huge = binary.LittleEndian.AppendUint32(huge, crc32.Checksum(huge, table))
	huge = append(huge, 1, 2, 3, 4, 5, 6, 7, 8) // payload CRC and a few bytes

	dir := t.TempDir()
	writeManifest(t, dir, append(frame([]byte{1, 2, 0}), huge...))
	assertLoads(t, dir, State{Tables: []Table{{Num: 2}}}, "huge length")
}

// The checksums are right, so only decoding can notice these.
func TestMalformedPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{"unknown tag", []byte{9, 1}},
		{"tag without a value", []byte{3}},
		{"add without a level", []byte{1, 2}},
		{"truncated number", []byte{3, 0x80}},
		{"level above 255", []byte{1, 2, 0xAC, 0x02}},
		{"removes an absent table", []byte{2, 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			writeManifest(t, dir, frame(tt.payload))
			if st, _, err := Load(dir); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Load = %+v, %v; want ErrCorrupt", st, err)
			}
		})
	}
}
