package lsmstore

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"lsmstore/internal/manifest"
)

// writeManifestState creates a manifest describing st.
func writeManifestState(t *testing.T, dir string, st manifest.State) {
	t.Helper()
	w, err := manifest.Create(dir, st)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// manifestTables returns the numbers of the tables the manifest lists.
func manifestTables(t *testing.T, dir string) []uint64 {
	t.Helper()
	st, exists, err := manifest.Load(dir)
	if err != nil || !exists {
		t.Fatalf("manifest.Load = exists %v, err %v", exists, err)
	}
	var nums []uint64
	for _, table := range st.Tables {
		nums = append(nums, table.Num)
	}
	return nums
}

// level0 lists the numbered tables at level 0.
func level0(nums ...uint64) []manifest.Table {
	var tables []manifest.Table
	for _, num := range nums {
		tables = append(tables, manifest.Table{Num: num})
	}
	return tables
}

func TestFlushIsRecordedInManifest(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(2<<10))
	padUntilTables(t, db, 3, "pad")
	lastSeq := db.lastSeq // no writer is running
	mustClose(t, db)

	listed, onDisk := manifestTables(t, dir), tablesOnDisk(t, dir)
	if len(listed) < 3 || !slices.Equal(listed, onDisk) {
		t.Fatalf("manifest lists %v, the directory holds %v", listed, onDisk)
	}
	st, _, err := manifest.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Everything listed is flushed, so its log number is below LogNum.
	if newest := listed[len(listed)-1]; st.LogNum <= newest {
		t.Errorf("LogNum = %d, want more than the newest table %d", st.LogNum, newest)
	}
	if st.LastSeq == 0 || st.LastSeq > lastSeq {
		t.Errorf("LastSeq = %d, want between 1 and %d", st.LastSeq, lastSeq)
	}
}

func TestOrphanTableIsRemoved(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")
	mustClose(t, db)
	mustClose(t, mustOpen(t, dir, nil)) // flushes the log: 000001.sst is listed

	// A table that nobody recorded, for example the output of a compaction that
	// crashed before reaching the manifest.
	orphan := filepath.Join(dir, tableName(9))
	writeTableFile(t, orphan, 50, "ghost", "boo")

	db = mustOpen(t, dir, nil)
	mustNotFound(t, db, "ghost")
	mustGet(t, db, "k", "v")
	if nums := tablesOnDisk(t, dir); slices.Contains(nums, 9) {
		t.Fatalf("the orphan table was not removed: %v", nums)
	}
}

// The table was renamed into place, but the crash came before the manifest
// recorded it. The log is still there and is the source of truth.
func TestCrashBeforeManifestAppend(t *testing.T) {
	dir := t.TempDir()
	writeManifestState(t, dir, manifest.State{LogNum: 1})
	writeLog(t, filepath.Join(dir, logName(1)), 1, "k", "from-log")
	// Different on purpose, to see which of the two was used.
	writeTableFile(t, filepath.Join(dir, tableName(1)), 1, "k", "from-table")

	db := mustOpen(t, dir, nil)
	mustGet(t, db, "k", "from-log")
	if got := manifestTables(t, dir); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("manifest lists %v, want [1]", got)
	}
}

// A log below LogNum is flushed even if no table carries its number, which is
// the normal case once tables get replaced.
func TestStaleLogIsNotReplayed(t *testing.T) {
	dir := t.TempDir()
	writeManifestState(t, dir, manifest.State{Tables: level0(2), LogNum: 3, LastSeq: 5})
	writeTableFile(t, filepath.Join(dir, tableName(2)), 5, "a", "1")
	writeLog(t, filepath.Join(dir, logName(1)), 1, "stale", "x")

	db := mustOpen(t, dir, nil)
	mustNotFound(t, db, "stale")
	mustGet(t, db, "a", "1")
	assertFiles(t, dir, "000002.sst", "000003.log")
}

// damagedDir holds a listed table, plus everything a successful Open would
// delete: a flushed log, a temporary file and an orphan table.
func damagedDir(t *testing.T, listed ...uint64) string {
	t.Helper()
	dir := t.TempDir()
	writeManifestState(t, dir, manifest.State{Tables: level0(listed...), LogNum: 5, LastSeq: 5})
	writeTableFile(t, filepath.Join(dir, tableName(2)), 5, "a", "1")
	writeLog(t, filepath.Join(dir, logName(1)), 1, "old", "x")
	writeLog(t, filepath.Join(dir, logName(5)), 6, "new", "y")
	writeTableFile(t, filepath.Join(dir, tableName(9)), 9, "orphan", "z")
	writeFile(t, filepath.Join(dir, "000007.sst.tmp"), []byte("half-written"))
	writeFile(t, filepath.Join(dir, "LOCK"), nil) // Open creates it anyway
	return dir
}

// assertOpenChangesNothing checks that Open fails and leaves every file as it was.
func assertOpenChangesNothing(t *testing.T, dir string) error {
	t.Helper()
	before := snapshotDir(t, dir)
	db, err := Open(dir, nil)
	if err == nil {
		db.Close()
		t.Fatal("Open succeeded on a damaged directory")
	}
	if after := snapshotDir(t, dir); !maps.Equal(before, after) {
		t.Fatalf("the failed Open changed the directory:\nbefore %q\nafter  %q", before, after)
	}
	return err
}

func TestMissingTableFailsOpen(t *testing.T) {
	assertOpenChangesNothing(t, damagedDir(t, 2, 4)) // there is no 000004.sst
}

func TestCorruptListedTableDeletesNothing(t *testing.T) {
	dir := damagedDir(t, 2)
	writeFile(t, filepath.Join(dir, tableName(2)), []byte("this is not a table, but it is long enough to hold a footer"))
	assertOpenChangesNothing(t, dir)
}

func TestCorruptManifestDeletesNothing(t *testing.T) {
	dir := damagedDir(t, 2)
	writeFile(t, filepath.Join(dir, manifest.FileName), []byte("this is not a manifest, not even a little bit"))
	err := assertOpenChangesNothing(t, dir)
	if !errors.Is(err, manifest.ErrCorrupt) {
		t.Fatalf("Open error = %v, want it to wrap manifest.ErrCorrupt", err)
	}
}

// Reusing a number below LogNum would mark the new log as already flushed, and
// the next Open would throw its data away.
func TestNewLogNumberNotBelowLogNum(t *testing.T) {
	dir := t.TempDir()
	writeManifestState(t, dir, manifest.State{LogNum: 50})

	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")
	mustClose(t, db)
	assertFiles(t, dir, "000050.log")

	db = mustOpen(t, dir, nil)
	mustGet(t, db, "k", "v")
}

// A directory written by Phase 2 has no manifest. All its tables are adopted,
// and the old rule decides which logs were already flushed.
func TestOpenAdoptsPhase2Directory(t *testing.T) {
	dir := t.TempDir()
	writeTableFile(t, filepath.Join(dir, tableName(1)), 1, "a", "1")
	writeTableFile(t, filepath.Join(dir, tableName(3)), 2, "b", "2")
	writeLog(t, filepath.Join(dir, logName(3)), 2, "flushed-already", "x")
	writeLog(t, filepath.Join(dir, logName(4)), 3, "c", "3")

	db := mustOpen(t, dir, nil)
	mustGet(t, db, "a", "1")
	mustGet(t, db, "b", "2")
	mustGet(t, db, "c", "3")
	mustNotFound(t, db, "flushed-already")
	if got := manifestTables(t, dir); !slices.Equal(got, []uint64{1, 3, 4}) {
		t.Fatalf("manifest lists %v, want [1 3 4]", got)
	}
}

// The table is written but cannot be recorded. Its log must be kept, or the
// next Open would delete the table as an orphan and nothing would be left.
func TestManifestAppendFailureKeepsData(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(1<<10))
	// Makes every later Append fail. The flush goroutine is still idle.
	if err := db.manifest.Close(); err != nil {
		t.Fatal(err)
	}

	acked := map[string]string{}
	var keys []string
	var putErr error
	for i := 0; i < 20000 && putErr == nil; i++ {
		key, value := fmt.Sprintf("key%05d", i), fmt.Sprintf("value-%d", i)
		if putErr = db.Put([]byte(key), []byte(value)); putErr == nil {
			acked[key] = value
			keys = append(keys, key)
		}
	}
	if putErr == nil {
		t.Fatal("Put never reported the failed manifest write")
	}
	checkModel(t, db, acked, keys, "after the failure")
	withTimeout(t, "Close", func() { db.Close() })

	db = mustOpen(t, dir, flushOpts(1<<10))
	checkModel(t, db, acked, keys, "after reopen")
}
