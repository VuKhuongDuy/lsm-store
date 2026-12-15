package lsmstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"lsmstore/internal/sstable"
)

// drainScan returns "key=value" for the rest of the iterator.
func drainScan(it *Iterator) []string {
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	return got
}

func newIter(t *testing.T, db *DB, start, end []byte) *Iterator {
	t.Helper()
	it, err := db.NewIterator(start, end)
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	t.Cleanup(func() { it.Close() })
	return it
}

func assertScan(t *testing.T, it *Iterator, want ...string) {
	t.Helper()
	got := drainScan(it)
	if err := it.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("scan = %q, want %q", got, want)
	}
}

// layeredDB spreads versions over two tables and the memtable. Each reopen
// turns the log into a table.
func layeredDB(t *testing.T) *DB {
	t.Helper()
	dir := t.TempDir()
	reopen := func(db *DB) *DB {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return mustOpen(t, dir, nil)
	}
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "a1")
	mustPut(t, db, "b", "b1")
	mustPut(t, db, "c", "c1")
	db = reopen(db)
	mustPut(t, db, "b", "b2")
	mustPut(t, db, "d", "d1")
	if err := db.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}
	db = reopen(db)
	mustPut(t, db, "a", "a2")
	mustPut(t, db, "e", "")
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestScanAcrossLayers(t *testing.T) {
	db := layeredDB(t)
	assertScan(t, newIter(t, db, nil, nil), "a=a2", "d=d1", "e=")
}

func TestScanBounds(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	for _, k := range []string{"a", "ab", "b", "c"} {
		mustPut(t, db, k, "v")
	}
	b := func(s string) []byte { return []byte(s) }
	tests := []struct {
		name       string
		start, end []byte
		want       []string
	}{
		{"all", nil, nil, []string{"a=v", "ab=v", "b=v", "c=v"}},
		{"end is exclusive", b("a"), b("b"), []string{"a=v", "ab=v"}},
		{"prefix key as end", b("a"), b("ab"), []string{"a=v"}},
		{"start between keys", b("aa"), nil, []string{"ab=v", "b=v", "c=v"}},
		{"empty start", b(""), b("ab"), []string{"a=v"}},
		{"empty end", nil, b(""), nil},
		{"start equals end", b("b"), b("b"), nil},
		{"start after end", b("c"), b("a"), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertScan(t, newIter(t, db, tt.start, tt.end), tt.want...)
		})
	}

	start, end := b("ab"), b("c")
	it := newIter(t, db, start, end)
	start[0], end[0] = 'z', 'z' // the iterator must have its own copies
	assertScan(t, it, "ab=v", "b=v")
}

func TestScanIsASnapshot(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	mustPut(t, db, "a", "newer")
	mustPut(t, db, "bb", "newer")
	if err := db.Delete([]byte("d")); err != nil {
		t.Fatal(err)
	}
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
		mustPut(t, db, string(it.Key())+"x", "written inside the loop") // no deadlock
	}
	if want := []string{"a=a2", "d=d1", "e="}; it.Err() != nil || !slices.Equal(got, want) {
		t.Fatalf("scan = %q, %v; want %q", got, it.Err(), want)
	}
}

func TestScanSurvivesFlush(t *testing.T) {
	db := mustOpen(t, t.TempDir(), flushOpts(2<<10))
	var want []string
	for i := 0; i < 200; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), "v")
		want = append(want, fmt.Sprintf("key%03d=v", i))
	}
	it := newIter(t, db, nil, nil)
	var got []string
	for i := 0; i < 50 && it.Next(); i++ {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	padUntilTables(t, db, tableCount(db)+3, "zz") // rotate and flush several times
	got = append(got, drainScan(it)...)
	if it.Err() != nil || !slices.Equal(got, want) {
		t.Fatalf("got %d entries, %v; want %d", len(got), it.Err(), len(want))
	}
}

func TestScanEndsWhileWriterAppends(t *testing.T) {
	db := mustOpen(t, t.TempDir(), flushOpts(4<<10))
	for i := 0; i < 100; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), "v")
	}
	it := newIter(t, db, nil, nil)

	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := db.Put([]byte(fmt.Sprintf("new%08d", i)), []byte("v")); err != nil {
				done <- err
				return
			}
		}
	}()
	var n int
	withTimeout(t, "scan", func() { n = len(drainScan(it)) })
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n != 100 || it.Err() != nil {
		t.Fatalf("scanned %d entries, %v; want 100", n, it.Err())
	}
}

func TestScanIncludesMemtableWhoseFlushFailed(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, tableName(1)), 0o755); err != nil {
		t.Fatal(err)
	}
	db := mustOpen(t, dir, flushOpts(1<<10))
	var want []string
	var putErr error
	for i := 0; i < 20000 && putErr == nil; i++ {
		key := fmt.Sprintf("key%05d", i)
		if putErr = db.Put([]byte(key), []byte("v")); putErr == nil {
			want = append(want, key+"=v")
		}
	}
	if putErr == nil {
		t.Fatal("Put never reported the failed flush")
	}
	assertScan(t, newIter(t, db, nil, nil), want...)
}

// A damaged newer table hides a delete. Returning the older value instead of
// an error would bring the key back to life.
func TestScanReportsCorruptTable(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "old")
	db.Close()
	db = mustOpen(t, dir, nil)
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	db.Close()
	mustOpen(t, dir, nil).Close() // flush the delete into the second table

	tables := tablesOnDisk(t, dir)
	flipByte(t, filepath.Join(dir, tableName(tables[len(tables)-1])), 0)

	it := newIter(t, mustOpen(t, dir, nil), nil, nil)
	if got := drainScan(it); len(got) != 0 {
		t.Fatalf("scan returned %q from a damaged database", got)
	}
	if !errors.Is(it.Err(), sstable.ErrCorrupt) || !errors.Is(it.Close(), sstable.ErrCorrupt) {
		t.Fatalf("Err = %v, want ErrCorrupt", it.Err())
	}
}

func TestIteratorAfterClose(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	if !it.Next() {
		t.Fatal("no first entry")
	}
	withTimeout(t, "Close", func() { db.Close() }) // an open iterator must not block Close
	if it.Next() || !errors.Is(it.Err(), ErrClosed) {
		t.Fatalf("Next after db.Close: Err = %v, want ErrClosed", it.Err())
	}
	if it.Key() != nil || it.Value() != nil {
		t.Fatal("Key or Value still set")
	}
	if _, err := db.NewIterator(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewIterator = %v, want ErrClosed", err)
	}
}

func TestIteratorClose(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	if !it.Next() {
		t.Fatal("no first entry")
	}
	key, value := it.Key(), it.Value()
	value[0] = 'X' // the caller's copy
	it.Next()
	if string(key) != "a" {
		t.Fatalf("an earlier key changed to %q", key)
	}
	mustGet(t, db, "a", "a2")
	if it.Close() != nil || it.Close() != nil || it.Next() {
		t.Fatal("Close must be repeatable and end the iteration")
	}
}

// An empty value must come back non-nil, from a table as well as from memory.
func TestScanEmptyValueIsNotNil(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "")
	db.Close()
	db = mustOpen(t, dir, nil) // "a" is now in a table
	mustPut(t, db, "b", "")    // "b" is in the memtable

	it := newIter(t, db, nil, nil)
	n := 0
	for ; it.Next(); n++ {
		if it.Value() == nil || len(it.Value()) != 0 {
			t.Fatalf("Value of %q = %#v, want a non-nil empty slice", it.Key(), it.Value())
		}
	}
	if n != 2 || it.Err() != nil {
		t.Fatalf("scanned %d entries, %v; want 2", n, it.Err())
	}
}
