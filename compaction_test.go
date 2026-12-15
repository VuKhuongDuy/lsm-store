package lsmstore

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"lsmstore/internal/manifest"
	"lsmstore/internal/sstable"
)

// compactOpts makes everything tiny, so that compaction happens all the time
// and reaches several levels.
func compactOpts() *Options {
	return &Options{SyncPolicy: SyncInterval, MemtableSize: 2 << 10, levelBaseSize: 8 << 10, tableFileSize: 2 << 10}
}

// waitCompaction returns once there is nothing left to flush or compact, or a
// background failure stopped the work.
func waitCompaction(t *testing.T, db *DB) {
	t.Helper()
	withTimeout(t, "compaction", func() {
		db.mu.Lock()
		defer db.mu.Unlock()
		for db.err == nil && (db.imm != nil || db.compacting || db.compactionLevel() >= 0) {
			db.cond.Wait()
		}
	})
}

// dumpLevel lists every entry stored in one level, in the order of its tables.
func dumpLevel(t *testing.T, db *DB, level int) []string {
	t.Helper()
	db.mu.RLock()
	defer db.mu.RUnlock()
	var got []string
	for _, tb := range db.levels[level] {
		it := tb.NewIterator()
		for it.Seek(nil, ^uint64(0)); it.Valid(); it.Next() {
			v := string(it.Value())
			if it.Kind() == 0 {
				v = "(deleted)"
			}
			got = append(got, string(it.Key())+"="+v)
		}
		if it.Err() != nil {
			t.Fatal(it.Err())
		}
	}
	return got
}

// checkLevels asserts what must always hold: a bounded L0, no overlap below it,
// and a manifest that matches both memory and disk.
func checkLevels(t *testing.T, db *DB, dir, ctx string) {
	t.Helper()
	waitCompaction(t, db)
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.err != nil {
		t.Fatalf("%s: background error: %v", ctx, db.err)
	}
	var nums []uint64
	for level, tables := range db.levels {
		var previous []byte
		for _, tb := range tables {
			nums = append(nums, tb.num)
			if level == 0 {
				continue
			}
			smallest, err := tb.Smallest()
			if err != nil {
				t.Fatal(err)
			}
			if previous != nil && bytes.Compare(previous, smallest) >= 0 {
				t.Fatalf("%s: tables of L%d overlap at %q", ctx, level, smallest)
			}
			previous = tb.Largest()
		}
	}
	if n := len(db.levels[0]); n >= l0Trigger {
		t.Fatalf("%s: %d tables left in L0", ctx, n)
	}
	slices.Sort(nums)
	if listed := manifestTables(t, dir); !slices.Equal(listed, nums) {
		t.Fatalf("%s: manifest lists %v, the DB holds %v", ctx, listed, nums)
	}
	if onDisk := tablesOnDisk(t, dir); !slices.Equal(onDisk, nums) {
		t.Fatalf("%s: the directory holds %v, the DB holds %v", ctx, onDisk, nums)
	}
}

// fourTables is a directory whose L0 is full, so opening it starts a
// compaction.
func fourTables(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "a", "a1"), put(2, "b", "b1"), put(3, "c", "c1"))
	writeTableEntries(t, dir, 2, put(4, "a", "a2"), put(5, "d", "d1"))
	writeTableEntries(t, dir, 3, del(6, "b"), put(7, "e", "e1"))
	writeTableEntries(t, dir, 4, put(8, "a", "a3"), del(9, "e"))
	writeManifestState(t, dir, manifest.State{Tables: level0(1, 2, 3, 4), LogNum: 5, LastSeq: 9})
	return dir
}

var (
	fourModel = map[string]string{"a": "a3", "c": "c1", "d": "d1"}
	fourKeys  = []string{"a", "b", "c", "d", "e"}
)

func TestCompactionKeepsOnlyTheNewestVersions(t *testing.T) {
	dir := fourTables(t)
	db := mustOpen(t, dir, compactOpts())
	waitCompaction(t, db)

	checkLevels(t, db, dir, "after compaction")
	if got, want := dumpLevel(t, db, 1), []string{"a=a3", "c=c1", "d=d1"}; !slices.Equal(got, want) {
		t.Fatalf("L1 = %q, want %q", got, want)
	}
	if len(db.levels[0]) != 0 {
		t.Fatalf("L0 still has %d tables", len(db.levels[0]))
	}
	checkModel(t, db, fourModel, fourKeys, "after compaction")
	mustClose(t, db)
	db = mustOpen(t, dir, compactOpts())
	checkModel(t, db, fourModel, fourKeys, "after reopen")
}

func TestCompactionCanLeaveNothing(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "a", "a1"))
	writeTableEntries(t, dir, 2, put(2, "b", "b1"))
	writeTableEntries(t, dir, 3, del(3, "a"))
	writeTableEntries(t, dir, 4, del(4, "b"))
	writeManifestState(t, dir, manifest.State{Tables: level0(1, 2, 3, 4), LogNum: 5, LastSeq: 4})

	db := mustOpen(t, dir, compactOpts())
	checkLevels(t, db, dir, "after compaction")
	if n := len(db.levels.all()); n != 0 {
		t.Fatalf("%d tables left, want none", n)
	}
	// The sequence numbers must not start over although no table holds them.
	mustClose(t, db)
	db = mustOpen(t, dir, compactOpts())
	if db.lastSeq != 4 {
		t.Fatalf("lastSeq = %d, want 4", db.lastSeq)
	}
}

// A tombstone must stay as long as something below still holds the key.
func TestTombstoneKeptWhileADeeperLevelHasTheKey(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "a", "old"), put(2, "m", "old"))
	writeTableEntries(t, dir, 2, del(3, "a"))
	writeTableEntries(t, dir, 3, put(4, "p", "1"))
	writeTableEntries(t, dir, 4, put(5, "q", "1"))
	writeTableEntries(t, dir, 5, del(6, "z")) // nothing below holds z
	tables := append([]manifest.Table{{Num: 1, Level: 2}}, level0(2, 3, 4, 5)...)
	writeManifestState(t, dir, manifest.State{Tables: tables, LogNum: 6, LastSeq: 6})

	db := mustOpen(t, dir, compactOpts())
	checkLevels(t, db, dir, "after compaction")
	if got, want := dumpLevel(t, db, 1), []string{"a=(deleted)", "p=1", "q=1"}; !slices.Equal(got, want) {
		t.Fatalf("L1 = %q, want %q", got, want)
	}
	mustNotFound(t, db, "a")
	mustGet(t, db, "m", "old")
	assertScan(t, newIter(t, db, nil, nil), "m=old", "p=1", "q=1")
}

func TestCompactionLeavesOtherTablesAlone(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "b", "old"), put(2, "d", "old"))
	writeTableEntries(t, dir, 2, put(3, "x", "far"), put(4, "z", "far"))
	writeTableEntries(t, dir, 3, put(5, "a", "1"))
	writeTableEntries(t, dir, 4, put(6, "b", "2"))
	writeTableEntries(t, dir, 5, put(7, "c", "3"))
	writeTableEntries(t, dir, 6, put(8, "d", "4"))
	tables := append([]manifest.Table{{Num: 1, Level: 1}, {Num: 2, Level: 1}}, level0(3, 4, 5, 6)...)
	writeManifestState(t, dir, manifest.State{Tables: tables, LogNum: 7, LastSeq: 8})

	db := mustOpen(t, dir, compactOpts())
	checkLevels(t, db, dir, "after compaction")
	nums := tablesOnDisk(t, dir)
	if !slices.Contains(nums, 2) || slices.Contains(nums, 1) {
		t.Fatalf("tables = %v; want 2 untouched and 1 replaced", nums)
	}
	want := []string{"a=1", "b=2", "c=3", "d=4", "x=far", "z=far"}
	if got := dumpLevel(t, db, 1); !slices.Equal(got, want) {
		t.Fatalf("L1 = %q, want %q", got, want)
	}
}

func TestIteratorSurvivesCompaction(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "a", "a1"), put(2, "b", "b1"))
	writeTableEntries(t, dir, 2, put(3, "a", "a2"))
	writeTableEntries(t, dir, 3, del(4, "b"), put(5, "c", "c1"))
	writeManifestState(t, dir, manifest.State{Tables: level0(1, 2, 3), LogNum: 4, LastSeq: 5})
	db := mustOpen(t, dir, compactOpts()) // three tables: not yet full

	it := newIter(t, db, nil, nil)
	for i := 0; slices.Contains(tablesOnDisk(t, dir), 1); i++ {
		mustPut(t, db, "a", fmt.Sprintf("newer-%d", i))
		mustPut(t, db, fmt.Sprintf("z%05d", i), "v")
		waitCompaction(t, db)
	}
	// The files it reads have been replaced and deleted.
	assertScan(t, it, "a=a2", "c=c1")
}

// The damage is in the second block, so it is only met in the middle of the
// merge, after some output has been written.
func TestCompactionReadErrorKeepsInputs(t *testing.T) {
	dir := fourTables(t)
	big := string(make([]byte, 5<<10)) // one entry per block
	writeTableEntries(t, dir, 2, put(4, "a", big), put(5, "d", big))
	flipByte(t, filepath.Join(dir, tableName(2)), 6<<10)
	db := mustOpen(t, dir, compactOpts())
	waitCompaction(t, db)

	if err := db.Put([]byte("x"), []byte("v")); !errors.Is(err, sstable.ErrCorrupt) {
		t.Fatalf("Put = %v, want the compaction error", err)
	}
	if got := tablesOnDisk(t, dir); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("tables on disk = %v, want the four inputs and nothing else", got)
	}
	if got := manifestTables(t, dir); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("manifest = %v", got)
	}
	var closeErr error
	withTimeout(t, "Close", func() { closeErr = db.Close() })
	if !errors.Is(closeErr, sstable.ErrCorrupt) {
		t.Fatalf("Close = %v, want the compaction error", closeErr)
	}
}

// The record may or may not have reached the disk, so neither the old tables
// nor the new ones may be deleted.
func TestCompactionManifestFailureKeepsAllFiles(t *testing.T) {
	dir := fourTables(t)
	opts := compactOpts()
	opts.noCompaction = true
	db := mustOpen(t, dir, opts)
	db.manifest.Close() // makes every later Append fail
	db.mu.Lock()
	db.noCompaction = false
	db.cond.Broadcast()
	db.mu.Unlock()
	waitCompaction(t, db)

	db.mu.RLock()
	failed := db.err
	db.mu.RUnlock()
	if failed == nil {
		t.Fatal("no error after the manifest write failed")
	}
	if got := tablesOnDisk(t, dir); len(got) <= 4 || !slices.Equal(got[:4], []uint64{1, 2, 3, 4}) {
		t.Fatalf("tables on disk = %v, want the inputs and the outputs", got)
	}
	checkModel(t, db, fourModel, fourKeys, "after the failure")
	db.Close()
	db = mustOpen(t, dir, compactOpts())
	checkModel(t, db, fourModel, fourKeys, "after reopen")
}

// A crash can fall on either side of the manifest record. Before it, the new
// tables are orphans; after it, the old ones are.
func TestCrashAroundCompaction(t *testing.T) {
	dir := fourTables(t)
	before := snapshotDir(t, dir)
	db := mustOpen(t, dir, compactOpts())
	waitCompaction(t, db)
	after := snapshotDir(t, dir)
	mustClose(t, db)

	beforeRecord := maps.Clone(after)
	maps.Copy(beforeRecord, before) // old manifest and inputs, plus the outputs
	afterRecord := maps.Clone(before)
	maps.Copy(afterRecord, after) // new manifest and outputs, plus the inputs

	for name, files := range map[string]map[string]string{"before": beforeRecord, "after": afterRecord} {
		dir := restoreDir(t, files)
		opts := compactOpts()
		opts.noCompaction = true
		db := mustOpen(t, dir, opts)
		checkModel(t, db, fourModel, fourKeys, "crash "+name+" the record")
		if listed, onDisk := manifestTables(t, dir), tablesOnDisk(t, dir); !slices.Equal(listed, onDisk) {
			t.Fatalf("%s: manifest lists %v, the directory holds %v", name, listed, onDisk)
		}
		mustClose(t, db)
	}
}

func TestModelWithCompaction(t *testing.T) {
	const (
		seed    = 20261216
		numOps  = 30000
		numKeys = 800
	)
	t.Logf("seed = %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed+1))
	dir := t.TempDir()
	db := mustOpen(t, dir, compactOpts())
	model := map[string]string{}
	var keys []string
	for i := 0; i < numKeys; i++ {
		keys = append(keys, fmt.Sprintf("key%04d", i))
	}
	expected := func() []string {
		var out []string
		for _, k := range keys { // already sorted
			if v, ok := model[k]; ok {
				out = append(out, k+"="+v)
			}
		}
		return out
	}

	var (
		it      *Iterator // a long-lived iterator, open across compactions
		want    []string
		deepest int
	)
	for op := 1; op <= numOps; op++ {
		key := keys[rng.IntN(numKeys)]
		if rng.IntN(4) == 0 {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatalf("op %d: %v", op, err)
			}
			delete(model, key)
		} else {
			value := fmt.Sprintf("value-%d", op)
			mustPut(t, db, key, value)
			model[key] = value
		}
		if got, err := db.Get([]byte(key)); string(got) != model[key] || (err != nil) != (model[key] == "") {
			t.Fatalf("op %d: Get(%q) = %q, %v; want %q", op, key, got, err, model[key])
		}

		if op%1000 == 0 {
			if it != nil {
				assertScan(t, it, want...)
				it.Close()
			}
			ctx := fmt.Sprintf("after %d ops", op)
			checkLevels(t, db, dir, ctx)
			checkModel(t, db, model, keys, ctx)
			assertScan(t, newIter(t, db, nil, nil), expected()...)
			for level, tables := range db.levels {
				if len(tables) > 0 {
					deepest = max(deepest, level)
				}
			}
			if op%5000 == 0 {
				mustClose(t, db)
				db = mustOpen(t, dir, compactOpts())
				checkModel(t, db, model, keys, ctx+" and reopen")
			}
			it, want = newIter(t, db, nil, nil), expected()
		}
	}
	if deepest < 2 {
		t.Fatalf("compaction only reached L%d", deepest)
	}
}

// Writes that outrun compaction must wait, not pile up in L0 forever.
func TestL0StaysBounded(t *testing.T) {
	db := mustOpen(t, t.TempDir(), compactOpts())
	worst := 0
	for i := 0; i < 20000; i++ {
		mustPut(t, db, fmt.Sprintf("key%05d", i%3000), "some-value-to-fill-the-memtable")
		if i%20 == 0 {
			db.mu.RLock()
			worst = max(worst, len(db.levels[0]))
			db.mu.RUnlock()
		}
	}
	if worst > l0Stop {
		t.Fatalf("L0 reached %d tables, limit %d", worst, l0Stop)
	}
}

func TestCloseDuringCompaction(t *testing.T) {
	dir := t.TempDir()
	model := map[string]string{}
	var keys []string
	db := mustOpen(t, dir, compactOpts())
	for round := 0; round < 30; round++ {
		for i := 0; i < 200; i++ {
			key, value := fmt.Sprintf("r%02d-%03d", round, i), "value"
			mustPut(t, db, key, value)
			model[key] = value
			keys = append(keys, key)
		}
		var closeErr error
		withTimeout(t, "Close", func() { closeErr = db.Close() })
		if closeErr != nil {
			t.Fatalf("round %d: Close: %v", round, closeErr)
		}
		db = mustOpen(t, dir, compactOpts())
	}
	checkModel(t, db, model, keys, "after many interrupted compactions")
	checkLevels(t, db, dir, "at the end")
}

// Without the manifest there is no telling which tables were replaced, and
// guessing wrong would bring deleted keys back.
func TestMissingManifestFailsOpen(t *testing.T) {
	dir := fourTables(t)
	writeFile(t, filepath.Join(dir, "LOCK"), nil) // Open creates it anyway
	if err := os.Remove(filepath.Join(dir, manifest.FileName)); err != nil {
		t.Fatal(err)
	}
	if err := assertOpenChangesNothing(t, dir); !errors.Is(err, manifest.ErrCorrupt) {
		t.Fatalf("Open = %v, want manifest.ErrCorrupt", err)
	}
}

// A crash during the very first Open leaves a table and its log, but no
// manifest yet. That must still recover.
func TestInterruptedFirstOpenIsAdopted(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 1, put(1, "a", "1"))
	writeLogEntries(t, filepath.Join(dir, logName(1)), put(1, "a", "1"))
	db := mustOpen(t, dir, nil)
	mustGet(t, db, "a", "1")
}

// Forces the situation TestL0StaysBounded only hits by luck: L0 is full and
// compaction has not started yet.
func TestWriterWaitsWhileL0IsFull(t *testing.T) {
	dir := t.TempDir()
	var nums []uint64
	for num := uint64(1); num <= l0Stop; num++ {
		writeTableEntries(t, dir, num, put(num, fmt.Sprintf("k%02d", num), "v"))
		nums = append(nums, num)
	}
	writeManifestState(t, dir, manifest.State{Tables: level0(nums...), LogNum: l0Stop + 1, LastSeq: l0Stop})

	opts := compactOpts()
	opts.pauseCompaction = true
	db := mustOpen(t, dir, opts)
	mustPut(t, db, "fills-the-memtable", string(make([]byte, 4<<10)))

	done := make(chan error, 1)
	go func() { done <- db.Put([]byte("needs-a-rotation"), []byte("v")) }()
	select {
	case err := <-done:
		t.Fatalf("Put returned %v although L0 is full", err)
	case <-time.After(200 * time.Millisecond):
	}

	db.mu.Lock()
	db.paused = false
	db.cond.Broadcast() // now compaction starts
	db.mu.Unlock()
	withTimeout(t, "Put", func() {
		if err := <-done; err != nil {
			t.Errorf("Put: %v", err)
		}
	})
	mustGet(t, db, "needs-a-rotation", "v")
}
