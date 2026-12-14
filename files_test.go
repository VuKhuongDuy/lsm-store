package lsmstore

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"lsmstore/internal/ikey"
	"lsmstore/internal/memtable"
	"lsmstore/internal/sstable"
)

// listFiles returns the names of the data files in dir, sorted. LOCK and
// MANIFEST are left out: every database directory has them.
func listFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir) // already sorted by name
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	names := []string{}
	for _, e := range entries {
		if e.Name() == "LOCK" || e.Name() == "MANIFEST" {
			continue
		}
		names = append(names, e.Name())
	}
	return names
}

// assertFiles checks that dir contains exactly the named files.
func assertFiles(t *testing.T, dir string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := listFiles(t, dir); !slices.Equal(got, want) {
		t.Fatalf("files in dir = %q, want %q", got, want)
	}
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestFileNames(t *testing.T) {
	tests := []struct {
		got, want string
	}{
		{logName(1), "000001.log"},
		{logName(1234567), "1234567.log"}, // wider than the padding
		{tableName(7), "000007.sst"},
	}
	for _, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("file name = %q, want %q", tt.got, tt.want)
		}
	}
}

func TestScanDir(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{
		// Deliberately out of order. 1000000 sorts before 000002 as a
		// string, so the result must be ordered by number.
		"1000000.log", "000002.log", "000009.sst", "000003.sst",
		"000004.sst.tmp",
		// Not ours: ignored.
		"notes.txt", "abc.log", "wal.log", ".sst", "000005.bak", "-00006.log",
	} {
		writeFile(t, filepath.Join(dir, name), nil)
	}
	if err := os.Mkdir(filepath.Join(dir, "2000000.log"), 0o755); err != nil {
		t.Fatal(err)
	}

	st, err := scanDir(dir)
	if err != nil {
		t.Fatalf("scanDir: %v", err)
	}
	if want := []uint64{2, 1000000}; !slices.Equal(st.logs, want) {
		t.Errorf("logs = %v, want %v", st.logs, want)
	}
	if want := []uint64{3, 9}; !slices.Equal(st.tables, want) {
		t.Errorf("tables = %v, want %v", st.tables, want)
	}
	if want := []string{"000004.sst.tmp"}; !slices.Equal(st.tmps, want) {
		t.Errorf("tmps = %q, want %q", st.tmps, want)
	}
	if st.maxNum != 1000000 {
		t.Errorf("maxNum = %d, want 1000000", st.maxNum)
	}
}

func TestScanEmptyDir(t *testing.T) {
	st, err := scanDir(t.TempDir())
	if err != nil {
		t.Fatalf("scanDir: %v", err)
	}
	if len(st.logs) != 0 || len(st.tables) != 0 || len(st.tmps) != 0 || st.maxNum != 0 {
		t.Fatalf("scanDir of an empty dir = %+v, want nothing", st)
	}
}

func TestWriteSSTableRoundTrip(t *testing.T) {
	mem := memtable.New()
	mem.Put(1, ikey.KindPut, []byte("a"), []byte("a1"))
	mem.Put(2, ikey.KindPut, []byte("b"), []byte("b2"))
	mem.Put(3, ikey.KindPut, []byte("a"), []byte("a3"))
	mem.Put(4, ikey.KindDelete, []byte("b"), nil)

	dir := t.TempDir()
	if err := writeSSTable(dir, 5, mem); err != nil {
		t.Fatalf("writeSSTable: %v", err)
	}
	assertFiles(t, dir, "000005.sst") // no .tmp left behind

	r, err := sstable.Open(filepath.Join(dir, "000005.sst"))
	if err != nil {
		t.Fatalf("sstable.Open: %v", err)
	}
	defer r.Close()

	if r.MaxSeq() != 4 {
		t.Errorf("MaxSeq = %d, want 4", r.MaxSeq())
	}
	// Every version must be in the table, including old ones and tombstones.
	tests := []struct {
		key      string
		snapshot uint64
		value    string
		kind     ikey.Kind
	}{
		{"a", 100, "a3", ikey.KindPut},
		{"a", 2, "a1", ikey.KindPut},
		{"b", 100, "", ikey.KindDelete},
		{"b", 3, "b2", ikey.KindPut},
	}
	for _, tt := range tests {
		value, kind, ok, err := r.Get([]byte(tt.key), tt.snapshot)
		if err != nil || !ok || kind != tt.kind || string(value) != tt.value {
			t.Errorf("Get(%q, %d) = %q, kind %d, ok %v, err %v; want %q, kind %d",
				tt.key, tt.snapshot, value, kind, ok, err, tt.value, tt.kind)
		}
	}
}

func TestWriteSSTableCleansUpOnError(t *testing.T) {
	t.Run("rename fails", func(t *testing.T) {
		mem := memtable.New()
		mem.Put(1, ikey.KindPut, []byte("a"), []byte("1"))

		// A directory in the way of the final name makes the rename fail.
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "000001.sst"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := writeSSTable(dir, 1, mem); err == nil {
			t.Fatal("writeSSTable succeeded, want an error")
		}
		assertFiles(t, dir, "000001.sst") // the .tmp file is gone
	})

	t.Run("empty memtable", func(t *testing.T) {
		dir := t.TempDir()
		if err := writeSSTable(dir, 1, memtable.New()); err == nil {
			t.Fatal("writeSSTable of an empty memtable succeeded, want an error")
		}
		assertFiles(t, dir)
	})
}
