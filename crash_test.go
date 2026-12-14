package lsmstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"lsmstore/internal/ikey"
	"lsmstore/internal/sstable"
	"lsmstore/internal/wal"
)

// writeLogPuts creates a WAL holding "k0".."k<n-1>" with values "v0".."v<n-1>"
// and sequence numbers 1..n.
func writeLogPuts(t *testing.T, path string, n int) {
	t.Helper()
	w, err := wal.Open(path, wal.Options{SyncAlways: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		e := wal.Entry{
			Seq:   uint64(i + 1),
			Kind:  ikey.KindPut,
			Key:   []byte(fmt.Sprintf("k%d", i)),
			Value: []byte(fmt.Sprintf("v%d", i)),
		}
		if err := w.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// A crash while a table was being written, before the rename, leaves the full
// log and a table file that stops in the middle.
func TestCrashBeforeRename(t *testing.T) {
	dir := t.TempDir()
	writeLogPuts(t, filepath.Join(dir, logName(1)), 5)

	// A real table cut in half, under the name the recovery flush will want.
	tmp := filepath.Join(dir, "000001"+tmpSuffix)
	writeTableFile(t, tmp, 99, "other", "from-the-half-written-table")
	fi, err := os.Stat(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(tmp, fi.Size()/2); err != nil {
		t.Fatal(err)
	}

	db := mustOpen(t, dir, nil)
	for i := 0; i < 5; i++ {
		mustGet(t, db, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	mustNotFound(t, db, "other") // nothing from the broken file leaked in
	if db.lastSeq != 5 {
		t.Fatalf("lastSeq = %d, want 5", db.lastSeq)
	}
	// The log became a proper table, and no half-written file remains.
	assertFiles(t, dir, "000001.sst", "000002.log")

	mustPut(t, db, "k0", "new")
	mustClose(t, db)
	db = mustOpen(t, dir, nil)
	mustGet(t, db, "k0", "new")
	mustGet(t, db, "k4", "v4")
}

// tableDir returns a directory holding one table, created the way a real run
// creates it: written by a DB and flushed by the next Open.
func tableDir(t *testing.T) (dir, tablePath string) {
	t.Helper()
	dir = t.TempDir()
	db := mustOpen(t, dir, nil)
	for i := 0; i < 5; i++ {
		mustPut(t, db, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	mustClose(t, db)
	mustClose(t, mustOpen(t, dir, nil)) // turns the log into 000001.sst
	tablePath = filepath.Join(dir, tableName(1))
	if _, err := os.Stat(tablePath); err != nil {
		t.Fatalf("the setup did not produce a table: %v", err)
	}
	return dir, tablePath
}

// flipByte damages one byte of a file.
func flipByte(t *testing.T, path string, offset int64) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if offset < 0 {
		offset += int64(len(data)) // counted from the end
	}
	data[offset] ^= 0xFF
	writeFile(t, path, data)
}

func TestCorruptTableIsReported(t *testing.T) {
	t.Run("a data block", func(t *testing.T) {
		dir, path := tableDir(t)
		flipByte(t, path, 0) // the first byte of the first data block

		// Data blocks are checked when they are read, so Open succeeds...
		db := mustOpen(t, dir, nil)
		// ...and the damage shows up as an error, never as a wrong answer.
		v, err := db.Get([]byte("k0"))
		if !errors.Is(err, sstable.ErrCorrupt) {
			t.Fatalf("Get = %q, %v; want an error wrapping sstable.ErrCorrupt", v, err)
		}
	})

	t.Run("the footer", func(t *testing.T) {
		dir, path := tableDir(t)
		flipByte(t, path, -1) // the last byte: part of the footer's checksum

		db, err := Open(dir, nil)
		if err == nil {
			db.Close()
			t.Fatal("Open succeeded with a damaged footer")
		}
		if !errors.Is(err, sstable.ErrCorrupt) {
			t.Fatalf("Open error = %v, want it to wrap sstable.ErrCorrupt", err)
		}
	})
}
