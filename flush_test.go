package lsmstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// flushOpts makes the memtable so small that rotation and flushing happen all
// the time. An entry costs roughly its key and value plus a fixed overhead, so
// a 2KB memtable holds a few dozen of the entries used below.
func flushOpts(memtableSize int) *Options {
	return &Options{SyncPolicy: SyncInterval, MemtableSize: memtableSize, noCompaction: true}
}

// tableCount returns how many tables the DB has finished flushing.
func tableCount(db *DB) int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.levels.all())
}

// padUntilTables writes filler keys until at least want tables exist. Flushing
// runs in the background, so this keeps writing while it waits.
func padUntilTables(t *testing.T, db *DB, want int, prefix string) {
	t.Helper()
	for i := 0; i < 50000; i++ {
		if tableCount(db) >= want {
			return
		}
		mustPut(t, db, fmt.Sprintf("%s-%06d", prefix, i), "filler-filler-filler-filler")
	}
	t.Fatalf("still %d tables after 50000 writes, want %d", tableCount(db), want)
}

// tablesOnDisk returns the numbers of the table files in dir.
func tablesOnDisk(t *testing.T, dir string) []uint64 {
	t.Helper()
	st, err := scanDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return st.tables
}

// withTimeout runs fn and fails the test if it does not return in time. fn runs
// in its own goroutine, so it must not call t.Fatal; it reports through its
// own variables instead.
func withTimeout(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not finish within 10s", what)
	}
}

// checkModel asserts that db holds exactly the entries of model over keys.
func checkModel(t *testing.T, db *DB, model map[string]string, keys []string, ctx string) {
	t.Helper()
	for _, k := range keys {
		if want, ok := model[k]; ok {
			got, err := db.Get([]byte(k))
			if err != nil || string(got) != want {
				t.Fatalf("%s: Get(%q) = %q, %v; want %q", ctx, k, got, err, want)
			}
		} else if v, err := db.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: Get(%q) = %q, %v; want ErrNotFound", ctx, k, v, err)
		}
	}
}

func TestFlushCreatesTables(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(2<<10))

	model := map[string]string{}
	var keys []string
	for i := 0; i < 300; i++ {
		key, value := fmt.Sprintf("key%03d", i), fmt.Sprintf("value-%d", i)
		mustPut(t, db, key, value)
		model[key] = value
		keys = append(keys, key)
	}
	checkModel(t, db, model, keys, "while running")
	mustClose(t, db)

	st, err := scanDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.tables) == 0 {
		t.Fatal("300 writes into a 2KB memtable produced no table")
	}
	// A log whose table exists was flushed completely and must be gone.
	for _, log := range st.logs {
		for _, table := range st.tables {
			if log == table {
				t.Fatalf("%s still exists next to %s", logName(log), tableName(table))
			}
		}
	}

	db = mustOpen(t, dir, flushOpts(2<<10))
	checkModel(t, db, model, keys, "after reopen")
}

func TestWritesNotLostAcrossRotation(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(2<<10))

	var keys []string
	for i := 0; i < 100; i++ {
		keys = append(keys, fmt.Sprintf("key%03d", i))
	}

	// Many overwrites and deletes over few keys, so versions of one key end up
	// spread over the memtable, the immutable memtable and several tables.
	model := map[string]string{}
	for i := 0; i < 1000; i++ {
		key := keys[(i*37)%len(keys)]
		if i%7 == 6 {
			mustDelete(t, db, key)
			delete(model, key)
		} else {
			value := fmt.Sprintf("value-%d", i)
			mustPut(t, db, key, value)
			model[key] = value
		}
		// Read back at once: the value must be found wherever it is now.
		checkModel(t, db, model, []string{key}, fmt.Sprintf("op %d", i))
	}
	checkModel(t, db, model, keys, "end of run")
	mustClose(t, db)

	if len(tablesOnDisk(t, dir)) == 0 {
		t.Fatal("no table was written, so no rotation was exercised")
	}

	db = mustOpen(t, dir, flushOpts(2<<10))
	checkModel(t, db, model, keys, "after reopen")
}

func TestTombstoneAcrossFlushedTables(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(2<<10))

	mustPut(t, db, "k", "value")
	// Once a table exists, the memtable that held "k" has been flushed.
	padUntilTables(t, db, 1, "pad1")
	mustGet(t, db, "k", "value")

	mustDelete(t, db, "k")
	// The delete goes to the current memtable. Two more tables guarantee that
	// it, too, has been flushed, even if an older memtable was still pending.
	padUntilTables(t, db, tableCount(db)+2, "pad2")

	// The newest table now holds the tombstone and an older one still holds
	// the value. The search must stop at the tombstone.
	mustNotFound(t, db, "k")
	mustClose(t, db)

	db = mustOpen(t, dir, flushOpts(2<<10))
	mustNotFound(t, db, "k")
}

func TestLargeValueForcesRotation(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(1<<10))

	big := strings.Repeat("x", 10<<10) // ten times the memtable size
	var putErr error
	withTimeout(t, "writing values larger than the memtable", func() {
		for _, key := range []string{"big1", "small", "big2", "big3"} {
			value := big
			if key == "small" {
				value = "s"
			}
			if putErr = db.Put([]byte(key), []byte(value)); putErr != nil {
				return
			}
		}
	})
	if putErr != nil {
		t.Fatalf("Put: %v", putErr)
	}

	mustGet(t, db, "big1", big)
	mustGet(t, db, "small", "s")
	mustGet(t, db, "big3", big)
	mustClose(t, db)

	db = mustOpen(t, dir, flushOpts(1<<10))
	mustGet(t, db, "big2", big)
	mustGet(t, db, "small", "s")
}

func TestConcurrentReadWriteDuringFlush(t *testing.T) {
	const goroutines, perGoroutine = 8, 300
	dir := t.TempDir()
	db := mustOpen(t, dir, flushOpts(2<<10))

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				key, value := fmt.Sprintf("g%d-k%d", g, i), fmt.Sprintf("g%d-v%d", g, i)
				if err := db.Put([]byte(key), []byte(value)); err != nil {
					t.Errorf("Put(%s): %v", key, err)
					return
				}
				// Keys do not overlap between goroutines, so a goroutine must
				// always read back what it wrote, even while the memtable it
				// wrote to is being flushed.
				got, err := db.Get([]byte(key))
				if err != nil || string(got) != value {
					t.Errorf("Get(%s) = %q, %v; want %q", key, got, err, value)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	model := map[string]string{}
	var keys []string
	for g := 0; g < goroutines; g++ {
		for i := 0; i < perGoroutine; i++ {
			key := fmt.Sprintf("g%d-k%d", g, i)
			model[key] = fmt.Sprintf("g%d-v%d", g, i)
			keys = append(keys, key)
		}
	}
	checkModel(t, db, model, keys, "after the writers finished")
	mustClose(t, db)

	if len(tablesOnDisk(t, dir)) == 0 {
		t.Fatal("no table was written, so no flush overlapped with the readers")
	}
	db = mustOpen(t, dir, flushOpts(2<<10))
	checkModel(t, db, model, keys, "after reopen")
}

func TestCloseDuringFlush(t *testing.T) {
	t.Run("right after a burst of writes", func(t *testing.T) {
		for _, n := range []int{1, 25, 100, 400, 700} {
			dir := t.TempDir()
			db := mustOpen(t, dir, flushOpts(2<<10))

			model := map[string]string{}
			var keys []string
			for i := 0; i < n; i++ {
				key, value := fmt.Sprintf("key%04d", i), fmt.Sprintf("value-%d", i)
				mustPut(t, db, key, value)
				model[key] = value
				keys = append(keys, key)
			}

			// A flush is very likely still running here.
			var closeErr error
			withTimeout(t, "Close", func() { closeErr = db.Close() })
			if closeErr != nil {
				t.Fatalf("%d writes: Close: %v", n, closeErr)
			}

			db = mustOpen(t, dir, flushOpts(2<<10))
			checkModel(t, db, model, keys, fmt.Sprintf("%d writes, after reopen", n))
		}
	})

	t.Run("while writers are still running", func(t *testing.T) {
		const writers = 4
		dir := t.TempDir()
		db := mustOpen(t, dir, flushOpts(2<<10))

		// Each writer records what it was told succeeded. Everything it was
		// told succeeded must survive; the Put that fails with ErrClosed must
		// not hang waiting for a flush that will never be requested again.
		acked := make([]map[string]string, writers)
		var wg sync.WaitGroup
		for g := 0; g < writers; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				mine := map[string]string{}
				defer func() { acked[g] = mine }()
				for i := 0; ; i++ {
					key, value := fmt.Sprintf("w%d-%06d", g, i), fmt.Sprintf("v%d", i)
					if err := db.Put([]byte(key), []byte(value)); err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Errorf("Put: %v, want nil or ErrClosed", err)
						}
						return
					}
					mine[key] = value
				}
			}(g)
		}

		time.Sleep(30 * time.Millisecond)
		var closeErr error
		withTimeout(t, "Close", func() { closeErr = db.Close() })
		if closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
		withTimeout(t, "the writers to stop", wg.Wait)

		db = mustOpen(t, dir, flushOpts(2<<10))
		total := 0
		for _, mine := range acked {
			var keys []string
			for k := range mine {
				keys = append(keys, k)
			}
			checkModel(t, db, mine, keys, "acknowledged writes after reopen")
			total += len(mine)
		}
		if total == 0 {
			t.Fatal("no write succeeded before Close; the test proves nothing")
		}
	})
}

// A failed flush must not lose data: the immutable memtable stays readable, the
// WAL files stay on disk, and writes report the error instead of growing the
// memtable without bound.
func TestFlushFailureKeepsDataReadable(t *testing.T) {
	dir := t.TempDir()
	// The first rotation flushes the memtable of 000001.log to 000001.sst. A
	// directory with that name makes the final rename fail.
	blocker := filepath.Join(dir, tableName(1))
	if err := os.Mkdir(blocker, 0o755); err != nil {
		t.Fatal(err)
	}

	db := mustOpen(t, dir, flushOpts(1<<10))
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
		t.Fatal("Put never reported the failed flush")
	}
	if errors.Is(putErr, ErrClosed) {
		t.Fatalf("Put error = %v, want the flush error", putErr)
	}

	// Data that was acknowledged is still readable, including what sits in the
	// memtable whose flush failed.
	checkModel(t, db, acked, keys, "after the failed flush")

	var closeErr error
	withTimeout(t, "Close", func() { closeErr = db.Close() })
	_ = closeErr // Close may report the earlier failure; what matters is that it returns

	// With the obstacle gone, recovery finds everything in the logs.
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	db = mustOpen(t, dir, flushOpts(1<<10))
	checkModel(t, db, acked, keys, "after reopen")
}
