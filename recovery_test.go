package lsmstore

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"lsmstore/internal/ikey"
	"lsmstore/internal/manifest"
	"lsmstore/internal/sstable"
	"lsmstore/internal/wal"
)

func mustClose(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func mustDelete(t *testing.T, db *DB, key string) {
	t.Helper()
	if err := db.Delete([]byte(key)); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
}

// writeLog creates a WAL file holding one put.
func writeLog(t *testing.T, path string, seq uint64, key, value string) {
	t.Helper()
	w, err := wal.Open(path, wal.Options{SyncAlways: true})
	if err != nil {
		t.Fatal(err)
	}
	e := wal.Entry{Seq: seq, Kind: ikey.KindPut, Key: []byte(key), Value: []byte(value)}
	if err := w.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeTableFile creates an SSTable holding one put.
func writeTableFile(t *testing.T, path string, seq uint64, key, value string) {
	t.Helper()
	w, err := sstable.NewWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	if err := w.Add([]byte(key), seq, ikey.KindPut, []byte(value)); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryFlushCreatesTable(t *testing.T) {
	dir := t.TempDir()

	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	mustDelete(t, db, "b")
	mustClose(t, db)
	assertFiles(t, dir, "000001.log")

	// Opening again turns the leftover log into a table with the same number,
	// removes that log, and starts a new one.
	db = mustOpen(t, dir, nil)
	assertFiles(t, dir, "000001.sst", "000002.log")
	mustGet(t, db, "a", "1") // now served by the table
	mustNotFound(t, db, "b")
	mustNotFound(t, db, "never-written")
}

func TestEmptyLogLeavesNoTable(t *testing.T) {
	dir := t.TempDir()

	for i := 0; i < 3; i++ {
		mustClose(t, mustOpen(t, dir, nil))
	}

	// Each Open replaces the empty log with a new one; no table is created.
	assertFiles(t, dir, "000003.log")
}

func TestSequenceContinuesAfterRecoveryFlush(t *testing.T) {
	dir := t.TempDir()

	db := mustOpen(t, dir, nil)
	mustPut(t, db, "x", "1")   // seq 1
	mustPut(t, db, "y", "1")   // seq 2
	mustPut(t, db, "k", "old") // seq 3
	mustClose(t, db)

	// This Open moves the data into a table. Nothing is written.
	mustClose(t, mustOpen(t, dir, nil))

	// Now the WAL is empty, so the sequence number can only come from the
	// table. If it restarted at 0, reads would use snapshot 0 and see nothing,
	// and new writes would get sequence numbers older than existing data.
	db = mustOpen(t, dir, nil)
	if db.lastSeq != 3 {
		t.Fatalf("lastSeq = %d, want 3", db.lastSeq)
	}
	mustGet(t, db, "k", "old")
	mustPut(t, db, "k", "new") // seq 4
	mustGet(t, db, "k", "new")
	mustClose(t, db)

	db = mustOpen(t, dir, nil)
	if db.lastSeq != 4 {
		t.Fatalf("lastSeq = %d, want 4", db.lastSeq)
	}
	mustGet(t, db, "k", "new")
	mustGet(t, db, "x", "1")
}

func TestNewerTableShadowsOlder(t *testing.T) {
	dir := t.TempDir()
	reopen := func(db *DB) *DB {
		mustClose(t, db)
		return mustOpen(t, dir, nil)
	}

	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "1")
	mustPut(t, db, "only-in-oldest", "yes")
	db = reopen(db)

	mustPut(t, db, "k", "2")
	mustGet(t, db, "k", "2") // memtable over table
	db = reopen(db)

	if len(db.levels.all()) != 2 {
		t.Fatalf("tables = %d, want 2", len(db.levels.all()))
	}
	mustGet(t, db, "k", "2") // newer table over older table
	mustGet(t, db, "only-in-oldest", "yes")

	mustDelete(t, db, "k")
	mustNotFound(t, db, "k") // tombstone in the memtable
	db = reopen(db)

	// The tombstone is now in the newest table. The search must stop there,
	// even though both older tables still hold a value for k.
	if len(db.levels.all()) != 3 {
		t.Fatalf("tables = %d, want 3", len(db.levels.all()))
	}
	mustNotFound(t, db, "k")
	mustGet(t, db, "only-in-oldest", "yes")
}

// A crash while a table was being written leaves a .tmp file behind. The log it
// came from still exists, so the file can simply be thrown away.
func TestOpenRemovesLeftoverTmp(t *testing.T) {
	dir := t.TempDir()
	writeLog(t, filepath.Join(dir, "000001.log"), 1, "k", "v")
	// A number that recovery does not reuse, so only an explicit cleanup can
	// remove this file.
	writeFile(t, filepath.Join(dir, "000009.sst.tmp"), []byte("half-written"))

	db := mustOpen(t, dir, nil)
	mustGet(t, db, "k", "v")

	for _, name := range listFiles(t, dir) {
		if filepath.Ext(name) == ".tmp" {
			t.Fatalf("leftover file %q was not removed", name)
		}
	}
}

// A crash after the table was renamed into place, but before its log was
// deleted, leaves both. The table is complete, so the log must be dropped.
func TestOpenDropsLogAlreadyFlushed(t *testing.T) {
	dir := t.TempDir()
	// The contents differ on purpose: if the log were replayed, it would be
	// flushed over the table and "from-log" would be returned.
	writeTableFile(t, filepath.Join(dir, "000001.sst"), 1, "k", "from-table")
	writeLog(t, filepath.Join(dir, "000001.log"), 1, "k", "from-log")

	db := mustOpen(t, dir, nil)
	mustGet(t, db, "k", "from-table")
	assertFiles(t, dir, "000001.sst", "000002.log")
}

// Table data was fsynced before its log was deleted, so a damaged table is real
// data loss. Open must report it rather than carry on without the table.
func TestOpenReportsCorruptTable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.sst")
	writeFile(t, path, []byte("this is not a table, but it is long enough to hold a footer"))
	writeManifestState(t, dir, manifest.State{Tables: level0(1), LogNum: 2})

	db, err := Open(dir, nil)
	if err == nil {
		db.Close()
		t.Fatal("Open succeeded with a corrupt table")
	}
	if !errors.Is(err, sstable.ErrCorrupt) {
		t.Fatalf("Open error = %v, want it to wrap sstable.ErrCorrupt", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the corrupt table must be left in place: %v", err)
	}
}

// Data blocks are only verified when read, so Get must pass the error on.
// Reporting ErrNotFound would hide data loss.
func TestGetReportsCorruptBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000002.sst")
	// An older table with a stale value: Get must not fall back to it.
	writeTableFile(t, filepath.Join(dir, "000001.sst"), 1, "k", "stale")
	writeTableFile(t, path, 2, "k", "value")

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xFF // the first byte of the first data block
	writeFile(t, path, data)
	writeManifestState(t, dir, manifest.State{Tables: level0(1, 2), LogNum: 3, LastSeq: 2})

	db := mustOpen(t, dir, nil)
	v, err := db.Get([]byte("k"))
	if !errors.Is(err, sstable.ErrCorrupt) {
		t.Fatalf("Get = %q, %v; want an error wrapping sstable.ErrCorrupt", v, err)
	}
}
