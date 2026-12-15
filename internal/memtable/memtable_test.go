package memtable

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"lsmstore/internal/ikey"
)

func TestGetNewestVisible(t *testing.T) {
	m := New()
	m.Put(1, ikey.KindPut, []byte("k"), []byte("v1"))
	m.Put(2, ikey.KindPut, []byte("k"), []byte("v2"))

	v, kind, ok := m.Get([]byte("k"), 2)
	if !ok || kind != ikey.KindPut || string(v) != "v2" {
		t.Fatalf("Get(k, 2) = %q, %v, %v; want v2, Put, true", v, kind, ok)
	}

	v, kind, ok = m.Get([]byte("k"), 1)
	if !ok || kind != ikey.KindPut || string(v) != "v1" {
		t.Fatalf("Get(k, 1) = %q, %v, %v; want v1, Put, true", v, kind, ok)
	}

	// A snapshot older than every write sees nothing.
	if _, _, ok := m.Get([]byte("k"), 0); ok {
		t.Fatal("Get(k, 0) must return ok=false")
	}
}

func TestGetMissingKey(t *testing.T) {
	m := New()
	m.Put(1, ikey.KindPut, []byte("kk"), []byte("v"))
	m.Put(2, ikey.KindPut, []byte("m"), []byte("v"))

	// "k" does not exist; "kk" (a longer key with "k" as prefix) must not match.
	if _, _, ok := m.Get([]byte("k"), 10); ok {
		t.Fatal("Get(k) must return ok=false, not match a different key")
	}
	// A key greater than every stored key.
	if _, _, ok := m.Get([]byte("z"), 10); ok {
		t.Fatal("Get(z) must return ok=false")
	}
	// Empty memtable.
	if _, _, ok := New().Get([]byte("a"), 10); ok {
		t.Fatal("empty memtable must return ok=false")
	}
}

func TestTombstone(t *testing.T) {
	m := New()
	m.Put(1, ikey.KindPut, []byte("k"), []byte("v"))
	m.Put(2, ikey.KindDelete, []byte("k"), nil)

	_, kind, ok := m.Get([]byte("k"), 2)
	if !ok || kind != ikey.KindDelete {
		t.Fatalf("Get(k, 2) = kind %v, ok %v; want KindDelete, true", kind, ok)
	}

	// An older snapshot still sees the value from before the delete.
	v, kind, ok := m.Get([]byte("k"), 1)
	if !ok || kind != ikey.KindPut || string(v) != "v" {
		t.Fatalf("Get(k, 1) = %q, %v, %v; want v, Put, true", v, kind, ok)
	}
}

func TestEmptyValueIsNotTombstone(t *testing.T) {
	m := New()
	m.Put(1, ikey.KindPut, []byte("k"), []byte{})

	v, kind, ok := m.Get([]byte("k"), 1)
	if !ok || kind != ikey.KindPut || len(v) != 0 {
		t.Fatalf("Get = %q, %v, %v; want empty, Put, true", v, kind, ok)
	}
}

func TestIteratorOrder(t *testing.T) {
	const n = 1000
	rng := rand.New(rand.NewPCG(1, 2))

	m := New()
	for i := 1; i <= n; i++ {
		// Short keys collide often, so the same-key seq ordering gets checked too.
		key := []byte(fmt.Sprintf("k%03d", rng.IntN(100)))
		m.Put(uint64(i), ikey.KindPut, key, []byte("v"))
	}

	it := m.NewIterator()
	it.SeekToFirst()

	count := 0
	var prevKey []byte
	var prevSeq uint64
	for ; it.Valid(); it.Next() {
		if count > 0 && ikey.Compare(prevKey, prevSeq, it.Key(), it.Seq()) >= 0 {
			t.Fatalf("wrong order at entry %d: (%q,%d) then (%q,%d)",
				count, prevKey, prevSeq, it.Key(), it.Seq())
		}
		prevKey = append(prevKey[:0], it.Key()...)
		prevSeq = it.Seq()
		count++
	}
	if count != n {
		t.Fatalf("iterated %d entries, want %d", count, n)
	}
}

func TestIteratorEmpty(t *testing.T) {
	it := New().NewIterator()
	it.SeekToFirst()
	if it.Valid() {
		t.Fatal("iterator over an empty memtable must not be Valid")
	}
}

func TestCopiesInput(t *testing.T) {
	m := New()
	key := []byte("key")
	value := []byte("value")
	m.Put(1, ikey.KindPut, key, value)

	// The caller mutates its slices after Put.
	key[0] = 'X'
	value[0] = 'X'

	v, _, ok := m.Get([]byte("key"), 1)
	if !ok || string(v) != "value" {
		t.Fatalf("Get(key) = %q, %v; want value, true (store must be unaffected)", v, ok)
	}
	if _, _, ok := m.Get([]byte("Xey"), 1); ok {
		t.Fatal("stored key changed along with the caller's slice")
	}
}

func TestApproximateSizeGrows(t *testing.T) {
	m := New()
	last := m.ApproximateSize()
	for i := 1; i <= 10; i++ {
		m.Put(uint64(i), ikey.KindPut, []byte(fmt.Sprintf("k%d", i)), []byte("value"))
		cur := m.ApproximateSize()
		if cur <= last {
			t.Fatalf("size did not grow after Put #%d: %d -> %d", i, last, cur)
		}
		last = cur
	}

	// Formula from the plan: len(key) + len(value) + 40 per entry.
	m2 := New()
	m2.Put(1, ikey.KindPut, []byte("abc"), []byte("12345"))
	if got, want := m2.ApproximateSize(), 3+5+40; got != want {
		t.Fatalf("ApproximateSize = %d, want %d", got, want)
	}
}

func TestConcurrentReadersOneWriter(t *testing.T) {
	const writes = 5000
	m := New()

	done := make(chan struct{})
	var readers sync.WaitGroup

	// 4 readers: 2 goroutines doing Get in a loop, 2 iterating in a loop.
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			rng := rand.New(rand.NewPCG(uint64(r), 7))
			for {
				select {
				case <-done:
					return
				default:
				}

				if r%2 == 0 {
					key := []byte(fmt.Sprintf("k%04d", rng.IntN(writes)))
					m.Get(key, uint64(writes))
					continue
				}

				it := m.NewIterator()
				var prevKey []byte
				var prevSeq uint64
				first := true
				for it.SeekToFirst(); it.Valid(); it.Next() {
					if !first && ikey.Compare(prevKey, prevSeq, it.Key(), it.Seq()) >= 0 {
						t.Errorf("iterator order broken while writes are in progress")
						return
					}
					prevKey = append(prevKey[:0], it.Key()...)
					prevSeq = it.Seq()
					first = false
				}
			}
		}(r)
	}

	// One writer.
	for i := 1; i <= writes; i++ {
		m.Put(uint64(i), ikey.KindPut, []byte(fmt.Sprintf("k%04d", i-1)), []byte("v"))
	}
	close(done)
	readers.Wait()

	// Once finished, every key must be readable.
	for i := 1; i <= writes; i++ {
		if _, _, ok := m.Get([]byte(fmt.Sprintf("k%04d", i-1)), uint64(writes)); !ok {
			t.Fatalf("missing key k%04d", i-1)
		}
	}
}

func TestIteratorSeek(t *testing.T) {
	m := New()
	m.Put(1, ikey.KindPut, []byte("b"), []byte("b1"))
	m.Put(3, ikey.KindPut, []byte("b"), []byte("b3"))
	m.Put(2, ikey.KindDelete, []byte("d"), nil)

	tests := []struct {
		name    string
		key     string
		seq     uint64
		wantKey string // "" means the iterator must be invalid
		wantSeq uint64
	}{
		{"before the first key", "a", 100, "b", 3},
		{"newest version", "b", 100, "b", 3},
		{"older snapshot", "b", 2, "b", 1},
		{"all versions too new", "b", 0, "d", 2},
		{"between keys", "c", 100, "d", 2},
		{"after the last key", "e", 100, "", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			it := m.NewIterator()
			it.Seek([]byte(tt.key), tt.seq)
			if tt.wantKey == "" {
				if it.Valid() {
					t.Fatalf("Valid at %q/%d, want invalid", it.Key(), it.Seq())
				}
				return
			}
			if !it.Valid() || string(it.Key()) != tt.wantKey || it.Seq() != tt.wantSeq {
				t.Fatalf("Seek(%q, %d): wrong position", tt.key, tt.seq)
			}
		})
	}
}
