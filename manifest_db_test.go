package lsmstore

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"lsmstore/internal/ikey"
	"lsmstore/internal/manifest"
	"lsmstore/internal/memtable"
	"lsmstore/internal/wal"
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

// put and del build the entries of hand-made logs and tables.
func put(seq uint64, key, value string) wal.Entry {
	return wal.Entry{Seq: seq, Kind: ikey.KindPut, Key: []byte(key), Value: []byte(value)}
}

func del(seq uint64, key string) wal.Entry {
	return wal.Entry{Seq: seq, Kind: ikey.KindDelete, Key: []byte(key)}
}

func writeLogEntries(t *testing.T, path string, entries ...wal.Entry) {
	t.Helper()
	w, err := wal.Open(path, wal.Options{SyncAlways: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := w.Append(e); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeTableEntries(t *testing.T, dir string, num uint64, entries ...wal.Entry) {
	t.Helper()
	mem := memtable.New()
	for _, e := range entries {
		mem.Put(e.Seq, e.Kind, e.Key, e.Value)
	}
	if err := writeSSTable(dir, num, mem); err != nil {
		t.Fatal(err)
	}
}

// restoreDir creates a directory holding exactly the given files.
func restoreDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		writeFile(t, filepath.Join(dir, name), []byte(content))
	}
	return dir
}

// recoveryDir is a directory left by a crash, with every kind of file recovery
// has to deal with. The expected contents are recoveryModel.
func recoveryDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	writeManifestState(t, dir, manifest.State{Tables: level0(2), LogNum: 3, LastSeq: 3})
	writeTableEntries(t, dir, 2, put(1, "a", "a1"), put(2, "b", "b1"), put(3, "c", "c1"))
	writeLogEntries(t, filepath.Join(dir, logName(3)), put(4, "a", "a2"), del(5, "b"))
	writeLogEntries(t, filepath.Join(dir, logName(4)), put(6, "d", "d1"), put(7, "a", "a3"))
	// Obsolete already: a replaced table and its log, both holding a key that
	// was deleted long ago, and an unfinished table.
	writeTableEntries(t, dir, 1, put(1, "zombie", "from-old-table"))
	writeLogEntries(t, filepath.Join(dir, logName(1)), put(1, "zombie", "from-old-log"))
	writeFile(t, filepath.Join(dir, "000007.sst.tmp"), []byte("half-written"))
	return dir
}

var (
	recoveryModel = map[string]string{"a": "a3", "c": "c1", "d": "d1"}
	recoveryKeys  = []string{"a", "b", "c", "d", "zombie", "fresh"}
)

// checkRecovers opens dir and checks the data, the files left, and that the
// database still works across one more restart.
func checkRecovers(t *testing.T, dir, ctx string) {
	t.Helper()
	db, err := Open(dir, fastOpts)
	if err != nil {
		t.Fatalf("%s: Open: %v", ctx, err)
	}
	checkModel(t, db, recoveryModel, recoveryKeys, ctx)
	if db.lastSeq != 7 {
		t.Fatalf("%s: lastSeq = %d, want 7", ctx, db.lastSeq)
	}
	if listed, onDisk := manifestTables(t, dir), tablesOnDisk(t, dir); !slices.Equal(listed, onDisk) {
		t.Fatalf("%s: manifest lists %v, the directory holds %v", ctx, listed, onDisk)
	}
	mustPut(t, db, "fresh", "yes")
	mustClose(t, db)

	db = mustOpen(t, dir, fastOpts)
	want := maps.Clone(recoveryModel)
	want["fresh"] = "yes"
	checkModel(t, db, want, recoveryKeys, ctx+", after another restart")
	mustClose(t, db)
}

// Recovery can itself be interrupted. This rebuilds the directory as it is at
// each point of Open and recovers again from there.
func TestCrashAtEveryRecoveryStep(t *testing.T) {
	before := snapshotDir(t, recoveryDir(t))

	// Run recovery once to learn what it produces.
	done := restoreDir(t, before)
	db := mustOpen(t, done, fastOpts)
	mustClose(t, db)
	after := snapshotDir(t, done)

	table, manifestFile := tableName(4), manifest.FileName
	if after[table] == "" || after[manifestFile] == before[manifestFile] {
		t.Fatalf("setup: recovery was expected to write %s and a new manifest", table)
	}

	// Stages before the new manifest is in place.
	early := map[string]map[string]string{
		"nothing done":           {},
		"table half written":     {"000004.sst.tmp": after[table][:len(after[table])/2]},
		"table not yet recorded": {table: after[table]},
		"manifest half written":  {table: after[table], manifestFile + ".tmp": after[manifestFile][:5]},
	}
	for name, extra := range early {
		files := maps.Clone(before)
		maps.Copy(files, extra)
		checkRecovers(t, restoreDir(t, files), name)
	}

	// After it, the obsolete files are deleted. Deletions are not synced one by
	// one, so after a power failure any subset of them may still be there.
	recorded := maps.Clone(before)
	recorded[table], recorded[manifestFile] = after[table], after[manifestFile]
	var obsolete []string
	for name := range before {
		if _, kept := after[name]; !kept {
			obsolete = append(obsolete, name)
		}
	}
	slices.Sort(obsolete)
	if len(obsolete) != 5 {
		t.Fatalf("setup: obsolete files = %q, want 5 of them", obsolete)
	}
	for mask := 0; mask < 1<<len(obsolete); mask++ {
		files := maps.Clone(recorded)
		var deleted []string
		for i, name := range obsolete {
			if mask&(1<<i) != 0 {
				delete(files, name)
				deleted = append(deleted, name)
			}
		}
		checkRecovers(t, restoreDir(t, files), fmt.Sprintf("recorded, deleted %q", deleted))
	}
}

// A directory without a manifest (written by Phase 2) may crash in the middle of
// its first recovery too: the new table exists, the manifest does not.
func TestCrashDuringAdoption(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 2, put(1, "a", "a1"), put(2, "b", "b1"), put(3, "c", "c1"))
	writeLogEntries(t, filepath.Join(dir, logName(3)), put(4, "a", "a2"), del(5, "b"))
	writeLogEntries(t, filepath.Join(dir, logName(4)), put(6, "d", "d1"), put(7, "a", "a3"))
	writeTableEntries(t, dir, 4, put(4, "a", "a2"), del(5, "b"), put(6, "d", "d1"), put(7, "a", "a3"))

	checkRecovers(t, dir, "table written, no manifest yet")
}

// The background flush records its table with one appended record. A crash can
// leave any part of it.
func TestCrashWhileRecordingAFlush(t *testing.T) {
	dir := t.TempDir()
	writeTableEntries(t, dir, 2, put(1, "a", "a1"), put(2, "b", "b1"), put(3, "c", "c1"))
	writeLogEntries(t, filepath.Join(dir, logName(3)), put(4, "a", "a2"), del(5, "b"))
	writeTableEntries(t, dir, 3, put(4, "a", "a2"), del(5, "b"))
	writeLogEntries(t, filepath.Join(dir, logName(4)), put(6, "d", "d1"), put(7, "a", "a3"))

	w, err := manifest.Create(dir, manifest.State{Tables: level0(2), LogNum: 3, LastSeq: 3})
	if err != nil {
		t.Fatal(err)
	}
	start := len(snapshotDir(t, dir)[manifest.FileName])
	if err := w.Append(manifest.Edit{Add: level0(3), LogNum: 4, LastSeq: 5}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	files := snapshotDir(t, dir)
	full := files[manifest.FileName]

	// From nothing of the record to all of it, the log of table 3 still there.
	for n := start; n <= len(full); n++ {
		files[manifest.FileName] = full[:n]
		checkRecovers(t, restoreDir(t, files), fmt.Sprintf("%d of %d bytes", n-start, len(full)-start))
	}
}

// Nothing may be deleted until the new manifest is safely written.
func TestFailedManifestWriteDeletesNothing(t *testing.T) {
	dir := recoveryDir(t)
	before := snapshotDir(t, dir)
	// A directory where the temporary manifest goes makes Create fail.
	blocker := filepath.Join(dir, manifest.FileName+".tmp")
	if err := os.Mkdir(blocker, 0o755); err != nil {
		t.Fatal(err)
	}

	if db, err := Open(dir, nil); err == nil {
		db.Close()
		t.Fatal("Open succeeded although the manifest could not be written")
	}
	for name, content := range before {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(got) != content {
			t.Fatalf("%s was deleted or changed by the failed Open: %v", name, err)
		}
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	checkRecovers(t, dir, "after removing the obstacle")
}
