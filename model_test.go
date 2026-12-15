package lsmstore

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"lsmstore/internal/wal"
)

// fastOpts avoids an fsync per write. These tests check logical correctness
// and recovery, not power-failure durability, and Close still syncs the WAL.
var fastOpts = &Options{SyncPolicy: SyncInterval}

// flushingOpts also shrinks the memtable so that the random workload below
// rotates and flushes constantly: values are up to 64 bytes and an entry costs
// about 80, so 16KB fills after roughly 200 writes.
var flushingOpts = &Options{SyncPolicy: SyncInterval, MemtableSize: 16 << 10, noCompaction: true}

// checkAgainstModel asserts that db holds exactly the entries of model, over
// the given key space. Keys missing from model must be reported as not found.
func checkAgainstModel(t *testing.T, db *DB, model map[string][]byte, keys []string, ctx string) {
	t.Helper()
	for _, k := range keys {
		got, err := db.Get([]byte(k))
		want, exists := model[k]
		if !exists {
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("%s: Get(%q) = %q, %v; want ErrNotFound", ctx, k, got, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: Get(%q) error: %v; want %q", ctx, k, err, want)
		}
		if got == nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: Get(%q) = %#v; want %#v", ctx, k, got, want)
		}
	}
}

func TestModelRandomOps(t *testing.T) {
	const (
		seed     = 20261123
		numOps   = 20000
		numKeys  = 200
		reopenAt = 1000
	)
	t.Logf("seed = %d (rerun with the same seed to reproduce a failure)", seed)
	rng := rand.New(rand.NewPCG(seed, seed+1))

	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%03d", i)
	}

	dir := t.TempDir()
	db, err := Open(dir, flushingOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()

	model := map[string][]byte{}

	for i := 0; i < numOps; i++ {
		key := keys[rng.IntN(numKeys)]
		ctx := fmt.Sprintf("op %d (seed %d)", i, seed)

		switch op := rng.IntN(10); {
		case op < 5: // Put
			value := make([]byte, rng.IntN(65)) // length 0..64
			for j := range value {
				value[j] = byte(rng.IntN(256))
			}
			if err := db.Put([]byte(key), value); err != nil {
				t.Fatalf("%s: Put: %v", ctx, err)
			}
			model[key] = bytes.Clone(value)

		case op < 7: // Delete
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatalf("%s: Delete: %v", ctx, err)
			}
			delete(model, key)

		default: // Get
			checkAgainstModel(t, db, model, []string{key}, ctx)
		}

		// Periodically restart the DB and compare the whole key space.
		if (i+1)%reopenAt == 0 {
			if err := db.Close(); err != nil {
				t.Fatalf("%s: Close: %v", ctx, err)
			}
			if db, err = Open(dir, flushingOpts); err != nil {
				t.Fatalf("%s: reopen: %v", ctx, err)
			}
			checkAgainstModel(t, db, model, keys, ctx+" after reopen")
			// Recovery leaves exactly the listed tables behind.
			if listed, onDisk := manifestTables(t, dir), tablesOnDisk(t, dir); !slices.Equal(listed, onDisk) {
				t.Fatalf("%s: manifest lists %v, the directory holds %v", ctx, listed, onDisk)
			}
		}
	}

	checkAgainstModel(t, db, model, keys, "end of run")

	// Without this the test could pass without ever reading from a table.
	if n := tableCount(db); n < 20 {
		t.Fatalf("only %d tables after %d operations; the run did not exercise flushing", n, numOps)
	}
}

// crashOp is one logged operation, used to rebuild the expected state.
type crashOp struct {
	key    string
	value  []byte
	delete bool
}

func TestCrashAtEveryWALOffset(t *testing.T) {
	const numOps = 30
	rng := rand.New(rand.NewPCG(7, 8))

	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"}

	// Write the reference WAL: numOps operations over a small key space.
	srcDir := t.TempDir()
	src, err := Open(srcDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	ops := make([]crashOp, numOps)
	for i := range ops {
		op := crashOp{key: keys[rng.IntN(len(keys))]}
		if i%4 == 3 {
			op.delete = true
			err = src.Delete([]byte(op.key))
		} else {
			op.value = []byte(fmt.Sprintf("value-%d", i))
			err = src.Put([]byte(op.key), op.value)
		}
		if err != nil {
			t.Fatalf("op %d: %v", i, err)
		}
		ops[i] = op
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(filepath.Join(srcDir, logName(1)))
	if err != nil {
		t.Fatal(err)
	}

	// modelAfter returns the expected state after applying the first k ops.
	modelAfter := func(k int) map[string][]byte {
		m := map[string][]byte{}
		for _, op := range ops[:k] {
			if op.delete {
				delete(m, op.key)
			} else {
				m[op.key] = op.value
			}
		}
		return m
	}

	for n := 0; n <= len(data); n++ {
		ctx := fmt.Sprintf("crash at WAL offset %d/%d", n, len(data))

		// A fresh directory each time: recovery leaves tables and new logs
		// behind, which must not leak into the next iteration.
		dir := t.TempDir()
		walPath := filepath.Join(dir, logName(1))
		if err := os.WriteFile(walPath, data[:n], 0o644); err != nil {
			t.Fatal(err)
		}

		// How many whole records fit in the first n bytes? Count them with
		// Replay on this very copy, before Open gets a chance to delete it.
		k := 0
		if _, err := wal.Replay(walPath, func(wal.Entry) error { k++; return nil }); err != nil {
			t.Fatalf("%s: Replay: %v", ctx, err)
		}
		want := modelAfter(k)

		// The recovered state must be exactly the first k operations.
		db, err := Open(dir, fastOpts)
		if err != nil {
			t.Fatalf("%s: Open: %v", ctx, err)
		}
		checkAgainstModel(t, db, want, keys, ctx)

		// A write after recovery must survive another restart.
		if err := db.Put([]byte("fresh"), []byte("yes")); err != nil {
			t.Fatalf("%s: Put after recovery: %v", ctx, err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("%s: Close: %v", ctx, err)
		}

		db, err = Open(dir, fastOpts)
		if err != nil {
			t.Fatalf("%s: second Open: %v", ctx, err)
		}
		want["fresh"] = []byte("yes")
		checkAgainstModel(t, db, want, append([]string{"fresh"}, keys...), ctx+" after second reopen")
		if err := db.Close(); err != nil {
			t.Fatalf("%s: second Close: %v", ctx, err)
		}
	}
}
