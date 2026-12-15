package lsmstore

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestModelScan compares range scans against a map while the database is being
// written to, flushed and reopened.
func TestModelScan(t *testing.T) {
	const (
		seed      = 20261215
		numOps    = 10000
		numKeys   = 200
		scanEvery = 100
		reopenAt  = 1000
	)
	t.Logf("seed = %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed+1))
	dir := t.TempDir()
	opts := flushOpts(4 << 10)
	db := mustOpen(t, dir, opts)
	model := map[string]string{}
	randomKey := func() string { return fmt.Sprintf("key%03d", rng.IntN(numKeys)) }

	applyRandomOps := func(n int) {
		for i := 0; i < n; i++ {
			key := randomKey()
			if rng.IntN(4) == 0 {
				if err := db.Delete([]byte(key)); err != nil {
					t.Fatal(err)
				}
				delete(model, key)
				continue
			}
			value := fmt.Sprintf("value-%d", rng.IntN(1<<30))
			mustPut(t, db, key, value)
			model[key] = value
		}
	}
	// randomBound is nil with probability 1/4, else a random key.
	randomBound := func() []byte {
		if rng.IntN(4) == 0 {
			return nil
		}
		return []byte(randomKey())
	}
	// expected returns the sorted "key=value" pairs of the model in [start, end).
	expected := func(start, end []byte) []string {
		var keys []string
		for k := range model {
			if (start == nil || k >= string(start)) && (end == nil || k < string(end)) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		var out []string
		for _, k := range keys {
			out = append(out, k+"="+model[k])
		}
		return out
	}

	for done := 0; done < numOps; done += scanEvery {
		applyRandomOps(scanEvery)

		start, end := randomBound(), randomBound()
		it := newIter(t, db, start, end)
		want := expected(start, end)
		applyRandomOps(50) // the iterator must not see these
		got := drainScan(it)
		if err := it.Close(); err != nil || !slices.Equal(got, want) {
			t.Fatalf("after %d ops: scan [%q, %q) = %q, %v; want %q", done, start, end, got, err, want)
		}

		if done%reopenAt == 0 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = mustOpen(t, dir, opts)
		}
	}

	// Without this the test could pass without ever reading from a table.
	if n := tableCount(db); n < 20 {
		t.Fatalf("only %d tables; the run did not exercise flushing", n)
	}
}
