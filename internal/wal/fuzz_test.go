package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// FuzzReplay feeds arbitrary bytes to Replay as if they were a WAL file.
// Whatever the content, Replay must not panic, must not fail, and must report
// a valid prefix that is stable when replayed again.
func FuzzReplay(f *testing.F) {
	// Seed corpus: a well-formed log, plus damaged variants of it.
	var valid []byte
	for _, e := range makeEntries(8) {
		rec, err := encode(e)
		if err != nil {
			f.Fatal(err)
		}
		valid = append(valid, rec...)
	}
	f.Add([]byte{})
	f.Add(valid)
	f.Add(valid[:len(valid)/2])                             // cut mid-record
	f.Add(valid[:5])                                        // cut inside the first header
	f.Add(append(bytes.Clone(valid), 0xFF, 0xFF, 0xFF))     // trailing garbage
	f.Add([]byte{0, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF, 1, 2}) // huge declared length
	flipped := bytes.Clone(valid)
	flipped[len(flipped)/2] ^= 0xFF
	f.Add(flipped) // one corrupted byte

	path := filepath.Join(f.TempDir(), "wal.log")

	// replay returns the number of entries and validBytes for the given content.
	replay := func(t *testing.T, data []byte) (count int, validBytes int64) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		validBytes, err := Replay(path, func(Entry) error {
			count++
			return nil
		})
		if err != nil {
			t.Fatalf("Replay returned an error on a readable file: %v", err)
		}
		return count, validBytes
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		count, validBytes := replay(t, data)

		if validBytes < 0 || validBytes > int64(len(data)) {
			t.Fatalf("validBytes = %d, outside [0, %d]", validBytes, len(data))
		}

		// The valid prefix must replay to exactly the same result on its own.
		// Otherwise "valid" would depend on the garbage that follows it.
		count2, validBytes2 := replay(t, data[:validBytes])
		if count2 != count || validBytes2 != validBytes {
			t.Fatalf("prefix replay = (%d entries, %d bytes), want (%d, %d)",
				count2, validBytes2, count, validBytes)
		}
	})
}
