package lsmstore

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// mustOpen opens a DB in dir and registers a Close for test cleanup.
// Close is idempotent, so tests may also close the DB themselves.
func mustOpen(t *testing.T, dir string, opts *Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustPut(t *testing.T, db *DB, key, value string) {
	t.Helper()
	if err := db.Put([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func mustGet(t *testing.T, db *DB, key, want string) {
	t.Helper()
	got, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func mustNotFound(t *testing.T, db *DB, key string) {
	t.Helper()
	if v, err := db.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) = %q, %v; want ErrNotFound", key, v, err)
	}
}

func TestPutGetDelete(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)

	mustPut(t, db, "a", "1")
	mustGet(t, db, "a", "1")

	// Overwrite.
	mustPut(t, db, "a", "2")
	mustGet(t, db, "a", "2")

	// Delete.
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	mustNotFound(t, db, "a")

	// Put after Delete sees the new value.
	mustPut(t, db, "a", "3")
	mustGet(t, db, "a", "3")

	// Deleting a key that never existed is not an error.
	if err := db.Delete([]byte("never-existed")); err != nil {
		t.Fatalf("Delete of missing key: %v", err)
	}
	mustNotFound(t, db, "never-existed")
}

func TestEmptyKeyRejected(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)

	for _, key := range [][]byte{nil, {}} {
		if err := db.Put(key, []byte("v")); !errors.Is(err, ErrEmptyKey) {
			t.Errorf("Put(%#v) error = %v, want ErrEmptyKey", key, err)
		}
		if _, err := db.Get(key); !errors.Is(err, ErrEmptyKey) {
			t.Errorf("Get(%#v) error = %v, want ErrEmptyKey", key, err)
		}
		if err := db.Delete(key); !errors.Is(err, ErrEmptyKey) {
			t.Errorf("Delete(%#v) error = %v, want ErrEmptyKey", key, err)
		}
	}
}

func TestEmptyValueIsNotDeleted(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)

	if err := db.Put([]byte("k"), []byte{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	v, err := db.Get([]byte("k"))
	if err != nil {
		t.Fatalf("Get: %v; an empty value must not look like a deleted key", err)
	}
	if v == nil || len(v) != 0 {
		t.Fatalf("Get = %#v, want a non-nil empty slice", v)
	}
}

func TestInputAndOutputAreCopied(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)

	// The caller mutates its slices after Put.
	key := []byte("key")
	value := []byte("value")
	if err := db.Put(key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'X'
	value[0] = 'X'
	mustGet(t, db, "key", "value")
	mustNotFound(t, db, "Xey")

	// The caller mutates the slice returned by Get.
	got, err := db.Get([]byte("key"))
	if err != nil {
		t.Fatal(err)
	}
	got[0] = 'X'
	mustGet(t, db, "key", "value")
}

func TestReopenRecovers(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(1, 2))
	model := map[string]string{}

	db := mustOpen(t, dir, nil)
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("key%03d", rng.IntN(100)) // few keys, so many overwrites
		if rng.IntN(10) < 3 {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatal(err)
			}
			delete(model, key)
		} else {
			value := fmt.Sprintf("value-%d", i)
			mustPut(t, db, key, value)
			model[key] = value
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = mustOpen(t, dir, nil)
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		if want, ok := model[key]; ok {
			mustGet(t, db, key, want)
		} else {
			mustNotFound(t, db, key)
		}
	}
}

func TestSequenceContinuesAfterReopen(t *testing.T) {
	dir := t.TempDir()

	// "k" gets seq 3. If the sequence counter were reset to 0 on Open, the
	// next write would get seq 1, which sorts as OLDER than seq 3, and the
	// stale value would win.
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "x", "1")
	mustPut(t, db, "y", "1")
	mustPut(t, db, "k", "old")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = mustOpen(t, dir, nil)
	mustPut(t, db, "k", "new")
	mustGet(t, db, "k", "new")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// The new value must also win after a second recovery.
	db = mustOpen(t, dir, nil)
	mustGet(t, db, "k", "new")
}

func TestTornTailThenWriteSurvives(t *testing.T) {
	dir := t.TempDir()

	db := mustOpen(t, dir, nil)
	for i := 0; i < 10; i++ {
		mustPut(t, db, fmt.Sprintf("k%d", i), "v")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash in the middle of the last record: chop 3 bytes.
	walPath := filepath.Join(dir, "wal.log")
	fi, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(walPath, fi.Size()-3); err != nil {
		t.Fatal(err)
	}

	// The torn record (k9) is lost; everything before it survives.
	db = mustOpen(t, dir, nil)
	for i := 0; i < 9; i++ {
		mustGet(t, db, fmt.Sprintf("k%d", i), "v")
	}
	mustNotFound(t, db, "k9")

	// A write after recovery must survive another reopen. This fails if the
	// garbage tail was not cut off before appending: the new record would sit
	// behind the garbage and the next replay would never reach it.
	mustPut(t, db, "fresh", "yes")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = mustOpen(t, dir, nil)
	mustGet(t, db, "fresh", "yes")
	for i := 0; i < 9; i++ {
		mustGet(t, db, fmt.Sprintf("k%d", i), "v")
	}
}

func TestUseAfterClose(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	mustPut(t, db, "a", "1")

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := db.Put([]byte("a"), []byte("2")); !errors.Is(err, ErrClosed) {
		t.Errorf("Put after Close = %v, want ErrClosed", err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Get after Close = %v, want ErrClosed", err)
	}
	if err := db.Delete([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Delete after Close = %v, want ErrClosed", err)
	}
	if err := db.Close(); err != nil {
		t.Errorf("second Close = %v, want nil", err)
	}
}

func TestConcurrentPutGet(t *testing.T) {
	const goroutines, perGoroutine = 8, 200
	db := mustOpen(t, t.TempDir(), nil)

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				key := []byte(fmt.Sprintf("g%d-k%d", g, i))
				value := []byte(fmt.Sprintf("g%d-v%d", g, i))
				if err := db.Put(key, value); err != nil {
					t.Errorf("Put(%s): %v", key, err)
					return
				}
				// Keys do not overlap between goroutines, so a goroutine
				// must always read back what it just wrote.
				got, err := db.Get(key)
				if err != nil || !bytes.Equal(got, value) {
					t.Errorf("Get(%s) = %q, %v; want %q", key, got, err, value)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	for g := 0; g < goroutines; g++ {
		for i := 0; i < perGoroutine; i++ {
			mustGet(t, db, fmt.Sprintf("g%d-k%d", g, i), fmt.Sprintf("g%d-v%d", g, i))
		}
	}
}

func TestOpenCreatesDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a", "b", "c")

	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")

	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		t.Fatalf("Open must create the directory: %v", err)
	}
}

func TestSyncPolicies(t *testing.T) {
	policies := []struct {
		name string
		opts *Options
	}{
		{"nil options (default)", nil},
		{"SyncAlways", &Options{SyncPolicy: SyncAlways}},
		{"SyncInterval default period", &Options{SyncPolicy: SyncInterval}},
		{"SyncInterval 5ms", &Options{SyncPolicy: SyncInterval, SyncInterval: 5 * time.Millisecond}},
	}

	for _, p := range policies {
		t.Run(p.name, func(t *testing.T) {
			dir := t.TempDir()
			db := mustOpen(t, dir, p.opts)
			mustPut(t, db, "k", "v")
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			db = mustOpen(t, dir, p.opts)
			mustGet(t, db, "k", "v")
		})
	}
}
