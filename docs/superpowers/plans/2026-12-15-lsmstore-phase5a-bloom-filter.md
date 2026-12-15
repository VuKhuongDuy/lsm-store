# LSMStore Phase 5a (Bloom filter) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `Get` bỏ qua được SSTable chắc chắn không chứa key, không phải đọc đĩa.

**Architecture:** Lúc ghi table, `Writer` dựng một bloom filter trên các user key và ghi nó thành một block nằm giữa data block và index block. Footer đã chừa sẵn chỗ cho vị trí của block này từ Phase 2. `Reader` giữ filter trong RAM và hỏi nó trước khi đọc data block.

**Tech Stack:** Go stdlib only (`hash/fnv`).

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 5 SSTable, mục 8 bước 5, mục 9, mục 10 Phase 5). Compaction là phần còn lại của Phase 5, có plan riêng.

## Global Constraints

- Chỉ stdlib. Go >= 1.22. Module `lsmstore`. Comment, tên test, thông báo lỗi trong code viết bằng tiếng Anh.
- Bloom filter 10 bit/key, ghi vào filter block đã chừa chỗ ở Phase 2.
- Mỗi block có checksum.
- `go test -race ./...` luôn phải sạch.

## Quyết định thiết kế

1. **Hash:** FNV-1a 64 bit, trộn thêm bằng finalizer của MurmurHash3, rồi double hashing: `h1` = 32 bit thấp, `h2` = 32 bit cao, vị trí thứ `i` là `(h1 + i*h2) % m`. Hash được ghi xuống đĩa nên phải giống nhau giữa các lần chạy; `hash/maphash` không dùng được.
2. **Tham số:** `k = 7`, `m = max(64, 10*n)` bit, làm tròn lên bội của 8. Là hằng số, không đưa vào `Options` (giống `TargetBlockSize`). Đo trên nhiều dạng key, n từ 500 đến 20.000: đoán nhầm trung bình 0,83%, tệ nhất 1,9%. Không có bước trộn thì có trường hợp lên tới 5,3%.
3. **Định dạng:** filter block = `bits | k (1 byte) | crc32 (4 byte)`. Bố cục file: `data blocks | filter block | index block | footer`.
4. **Tương thích:** table cũ có filter size = 0, vẫn đọc được, chỉ là không có filter. Magic không đổi.
5. **Filter hỏng:** `Open` trả `ErrCorrupt`, giống index hỏng. Không âm thầm bỏ qua.

## Review Focus

1. Filter trả lời "không" cho key có trong table (kể cả key chỉ có tombstone): giá trị cũ ở table sau sẽ sống lại. (Task 1, 3)
2. Table đã ghi trước bản này phải mở và đọc được như cũ. (Task 2)
3. Filter block hỏng hoặc footer trỏ sai chỗ: `ErrCorrupt`, không panic, không cấp phát bộ nhớ khổng lồ. (Task 2)
4. Hash hoặc cách xếp bit bị đổi về sau: table cũ trả lời sai. Phải có test ghim giá trị cụ thể. (Task 1)
5. Table rất nhỏ (1 key) hoặc một key có rất nhiều version: không chia cho 0, filter không phình theo số version. (Task 1, 2)

## File Structure

```
internal/sstable/bloom.go          // hash, build, parse, query
internal/sstable/bloom_test.go     // the filter itself and how tables use it
internal/sstable/sstable.go        // MODIFY: write, load and consult the filter
internal/sstable/sstable_test.go   // MODIFY: TestFooter expects a filter block
internal/sstable/fuzz_test.go      // MODIFY: FuzzParseFilter
```

---

### Task 1: Bloom filter trong bộ nhớ

**Files:** Create `internal/sstable/bloom.go`, `bloom_test.go`; Modify `fuzz_test.go`.

**Interfaces:**
- Produces:

```go
const bloomBitsPerKey, bloomProbes = 10, 7

func keyHash(key []byte) uint64
func buildFilter(hashes []uint64) []byte            // bits | k, without checksum
type bloomFilter []byte                             // nil means "no filter"
func parseFilter(contents []byte) (bloomFilter, error) // ErrCorrupt if len < 2, k == 0 or k > 30
func (f bloomFilter) mayContain(key []byte) bool    // nil filter: always true
```

- [ ] **Step 1: Viết test thất bại** (`bloom_test.go`)

```go
func filterOf(keys ...string) []byte {
	var hashes []uint64
	for _, k := range keys {
		hashes = append(hashes, keyHash([]byte(k)))
	}
	return buildFilter(hashes)
}

// The filter is stored on disk, so neither the hash nor the bit layout may change.
func TestFilterFormatIsStable(t *testing.T) {
	for key, want := range map[string]uint64{"": 0xefd01f60ba992926, "a": 0x82a2a958a9bece5b} {
		if got := keyHash([]byte(key)); got != want {
			t.Errorf("keyHash(%q) = %#x, want %#x", key, got, want)
		}
	}
	want := []byte{0x00, 0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 7}
	if got := filterOf("a"); !bytes.Equal(got, want) {
		t.Errorf("filter of \"a\" = %#v, want %#v", got, want)
	}
}

func TestFilterAccuracy(t *testing.T) {
	for _, n := range []int{1, 10, 1000, 10000} {
		var keys []string
		for i := 0; i < n; i++ {
			keys = append(keys, fmt.Sprintf("key%06d", 2*i))
		}
		f, err := parseFilter(filterOf(keys...))
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			if !f.mayContain([]byte(k)) {
				t.Fatalf("n=%d: false negative for %q", n, k)
			}
		}
		falsePositives := 0
		for i := 0; i < 10000; i++ {
			if f.mayContain(fmt.Appendf(nil, "key%06d", 2*i+1)) {
				falsePositives++
			}
		}
		if falsePositives > 300 { // 3% of 10000; about 1% is expected
			t.Errorf("n=%d: %d false positives in 10000", n, falsePositives)
		}
	}
}

func TestParseFilterRejectsNonsense(t *testing.T) {
	for _, bad := range [][]byte{nil, {}, {7}, {0xFF, 0}, {0xFF, 31}} {
		if _, err := parseFilter(bad); !errors.Is(err, ErrCorrupt) {
			t.Errorf("parseFilter(%v) = %v, want ErrCorrupt", bad, err)
		}
	}
	if !bloomFilter(nil).mayContain([]byte("a")) {
		t.Error("a missing filter must not rule anything out")
	}
}
```

Trong `fuzz_test.go`:

```go
// FuzzParseFilter: any bytes either fail with ErrCorrupt or are safe to query.
func FuzzParseFilter(f *testing.F) {
	f.Add(buildFilter([]uint64{keyHash([]byte("a"))}), []byte("a"))
	f.Add([]byte{0, 30}, []byte{})
	f.Fuzz(func(t *testing.T, contents, key []byte) {
		filter, err := parseFilter(contents)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("parseFilter error = %v, want ErrCorrupt", err)
			}
			return
		}
		filter.mayContain(key)
	})
}
```

- [ ] **Step 2:** `go test ./internal/sstable -run Filter` → FAIL (`undefined: keyHash`).
- [ ] **Step 3:** Cài `bloom.go` theo Quyết định 1–3.
- [ ] **Step 4:** `go test -race ./internal/sstable` → PASS. `go test ./internal/sstable -run '^$' -fuzz FuzzParseFilter -fuzztime 30s -fuzzminimizetime 1x` → không lỗi.
- [ ] **Step 5:** `git add internal/sstable && git commit -m "feat(sstable): bloom filter"`

### Task 2: Ghi filter vào table và đọc lại

**Files:** Modify `internal/sstable/sstable.go`, `sstable_test.go`, `bloom_test.go`.

**Interfaces:**
- Consumes: `keyHash`, `buildFilter`, `parseFilter` (Task 1); `blockBuilder`, `writeBlock`, `readBlock`, `handle.fitsIn`.
- Produces: `Reader.filter bloomFilter`; `encodeFooter(index, filter handle, maxSeq uint64) []byte`; `decodeFooter(f []byte) (index, filter handle, maxSeq uint64, err error)`.

- [ ] **Step 1: Viết test thất bại.** Sửa `TestFooter`: thay đoạn đòi `(0, 0)` bằng

```go
	filterOffset, filterSize := field(2), field(3)
	if filterSize == 0 || filterOffset+filterSize != indexOffset {
		t.Errorf("filter handle = (%d, %d), want a block ending where the index starts (%d)",
			filterOffset, filterSize, indexOffset)
	}
```

Thêm vào `bloom_test.go`:

```go
// footerWithFilter builds a footer that points at both an index and a filter.
func footerWithFilter(index, filter handle) []byte {
	return encodeFooter(index, filter, 1)
}

func openBytes(t *testing.T, data []byte) (*Reader, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "table.sst")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path)
	if err == nil {
		t.Cleanup(func() { r.Close() })
	}
	return r, err
}

func TestTableWithoutFilterStillReads(t *testing.T) {
	var data, index blockBuilder
	data.add([]byte("a"), 1, ikey.KindPut, []byte("v"))
	raw := bytes.Clone(data.finish())
	index.add([]byte("a"), 1, ikey.KindPut, handle{offset: 0, size: uint64(len(raw))}.encode())
	idx := index.finish()

	file := append(raw, idx...)
	file = append(file, makeFooter(uint64(len(raw)), uint64(len(idx)), testMagic)...)
	r, err := openBytes(t, file)
	if err != nil {
		t.Fatal(err)
	}
	if v, _, ok, err := r.Get([]byte("a"), 1); err != nil || !ok || string(v) != "v" {
		t.Fatalf("Get = %q, %v, %v", v, ok, err)
	}
}

func TestBadFilterRejected(t *testing.T) {
	seal := func(contents ...byte) []byte {
		b := blockBuilder{buf: contents}
		return b.finish()
	}
	var empty blockBuilder
	index := empty.finish() // a valid index block with no entries

	const body = 100 // bytes in front of the index block
	tests := []struct {
		name   string
		filter handle
		block  []byte // written at offset 0
	}{
		{"huge size", handle{0, 1 << 40}, nil},
		{"overlaps the index", handle{body - 4, 8}, nil},
		{"offset plus size overflows", handle{^uint64(0) - 10, 100}, nil},
		{"smaller than a checksum", handle{0, 2}, nil},
		{"wrong checksum", handle{0, 20}, nil},
		{"no probe count", handle{0, 5}, seal(7)},
		{"zero probes", handle{0, 6}, seal(0xFF, 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := make([]byte, body)
			copy(file, tt.block)
			file = append(file, index...)
			file = append(file, footerWithFilter(handle{body, uint64(len(index))}, tt.filter)...)
			var err error
			alloc := allocatedBy(func() { _, err = openBytes(t, file) })
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Open error = %v, want ErrCorrupt", err)
			}
			if alloc > 1<<20 {
				t.Fatalf("Open allocated %d bytes", alloc)
			}
		})
	}
}

func TestFilterCountsEachKeyOnce(t *testing.T) {
	var entries []entry
	for seq := 1000; seq >= 1; seq-- {
		entries = append(entries, entry{key: []byte("a"), seq: uint64(seq), kind: ikey.KindPut})
	}
	r := newTable(t, entries)
	if len(r.filter) != 9 { // 64 bits and the probe count
		t.Fatalf("filter is %d bytes, want 9", len(r.filter))
	}
}
```

- [ ] **Step 2:** `go test ./internal/sstable` → FAIL (build: `encodeFooter` nhận sai số tham số, `r.filter undefined`).
- [ ] **Step 3:** Trong `Writer.Add`, gom `keyHash(key)` một lần cho mỗi user key (so với `lastKey` trước khi ghi đè nó). `Finish` ghi filter block sau data block cuối, trước index. `Reader.load` đọc filter khi size khác 0, kiểm tra `filter.fitsIn(index.offset)` trước khi cấp phát, rồi `parseFilter`. Cập nhật comment mô tả định dạng ở đầu file.
- [ ] **Step 4:** `go test -race ./...` → PASS.
- [ ] **Step 5:** `git add internal/sstable && git commit -m "feat(sstable): store a bloom filter in each table"`

### Task 3: `Get` dùng filter

**Files:** Modify `internal/sstable/sstable.go`, `bloom_test.go`, spec mục 10.

**Interfaces:**
- Consumes: `Reader.filter`, `bloomFilter.mayContain`.

- [ ] **Step 1: Viết test và benchmark.** Damage mọi data block: `Get` nào đọc đĩa sẽ báo lỗi, nên đếm lỗi là đếm số lần đọc.

```go
func TestGetSkipsBlocksTheFilterRulesOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := genEntries(2000) // includes keys that only have a tombstone
	writeTable(t, path, entries)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range openTable(t, path).index {
		raw[e.block.offset] ^= 0xFF
	}
	r, err := openBytes(t, raw)
	if err != nil {
		t.Fatal(err)
	}

	// A stored key is never ruled out.
	for _, e := range entries {
		if _, _, _, err := r.Get(e.key, ^uint64(0)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Get(%q) = %v; the filter skipped a key that is there", e.key, err)
		}
	}
	// An absent key almost never reaches the disk.
	reads := 0
	for i := 0; i < 1000; i++ {
		if _, _, ok, err := r.Get(fmt.Appendf(nil, "key%05d", 2*i+1), ^uint64(0)); err != nil {
			reads++
		} else if ok {
			t.Fatal("found an absent key")
		}
	}
	if reads > 30 {
		t.Fatalf("%d of 1000 absent keys read a block", reads)
	}
}

func BenchmarkGetAbsent(b *testing.B) {
	path := filepath.Join(b.TempDir(), "table.sst")
	w, err := NewWriter(path)
	if err != nil {
		b.Fatal(err)
	}
	for _, e := range genEntries(20000) {
		if err := w.Add(e.key, e.seq, e.kind, e.value); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		b.Fatal(err)
	}
	r, err := Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Get(fmt.Appendf(nil, "key%05d", 2*(i%10000)+1), ^uint64(0))
	}
}
```

- [ ] **Step 2:** `go test ./internal/sstable -run SkipsBlocks` → FAIL (`1000 of 1000 absent keys read a block`). Ghi lại số của `go test ./internal/sstable -run '^$' -bench GetAbsent`.
- [ ] **Step 3:** Đầu `Reader.Get`: `if !r.filter.mayContain(key)` thì trả "không có".
- [ ] **Step 4:** Chạy lại benchmark và so với số ở Step 2. `go vet ./... && gofmt -l . && go test -race ./...` → sạch.
- [ ] **Step 5:** Thêm vào spec mục 10, dưới Phase 5: *Đã chốt khi làm bloom filter:* FNV-1a + double hashing, 7 lần thử; filter block nằm trước index; table không có filter vẫn đọc được; filter hỏng làm `Open` báo lỗi.
- [ ] **Step 6:** `git add internal/sstable docs && git commit -m "feat(sstable): skip tables that cannot hold the key"`
