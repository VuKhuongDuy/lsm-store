package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// FuzzLoad feeds arbitrary bytes to Load as a manifest file. It must not panic,
// and may only fail with ErrCorrupt.
func FuzzLoad(f *testing.F) {
	first := frame([]byte{1, 2, 0, 3, 3, 4, 100})
	both := append(append([]byte{}, first...), frame([]byte{2, 2, 1, 7, 1})...)

	f.Add([]byte{})
	f.Add(first)
	f.Add(both)
	f.Add(both[:len(both)-3])       // unfinished last record
	f.Add(make([]byte, 40))         // zeros
	f.Add([]byte{1, 2, 0, 3, 3})    // a payload without a header
	f.Add([]byte{2, 7, 9, 9, 0x80}) // nonsense

	dir := f.TempDir()
	path := filepath.Join(dir, FileName)

	check := func(t *testing.T, content []byte) {
		t.Helper()
		if err := os.WriteFile(path, content, 0o644); err != nil {
			t.Fatal(err)
		}
		st, _, err := Load(dir)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Load error = %v, want ErrCorrupt", err)
			}
			return
		}
		for i := 1; i < len(st.Tables); i++ {
			if st.Tables[i-1].Num >= st.Tables[i].Num {
				t.Fatalf("tables not strictly ascending: %+v", st.Tables)
			}
		}
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		check(t, data)
		// The fuzzer cannot forge checksums, so also use the input as a payload
		// with correct ones. That puts the garbage in front of the decoder.
		check(t, frame(data))
	})
}
