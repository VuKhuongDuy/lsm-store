# LSMStore Phase 4 (Merging iterator và range scan) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Làm từng task một, dừng lại sau mỗi bước viết test và mỗi bước viết code để người học đọc. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Quét được một khoảng key theo thứ tự trên memtable, immutable memtable và mọi SSTable, qua một `Iterator` công khai có snapshot ổn định.

**Architecture:** Mỗi nguồn dữ liệu có một iterator đi theo thứ tự `ikey.Compare` (userKey tăng, seq giảm). `internal/iterator` trộn chúng bằng heap và không lọc gì. `lsmstore.Iterator` lọc theo snapshot, giữ version mới nhất của mỗi key và bỏ tombstone.

**Tech Stack:** Go stdlib only (`container/heap`, `sort`, `bytes`).

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 2, mục 5 Iterator, mục 7, mục 8 bước 4, mục 10 Phase 4).

## Global Constraints

- Chỉ stdlib. Go >= 1.22. Module `lsmstore`. Comment, tên test, thông báo lỗi trong code viết bằng tiếng Anh.
- Key và value là `[]byte`.
- Iterator giữ snapshot theo sequence number trong suốt vòng đời; bỏ phiên bản cũ và tombstone.
- `go test -race ./...` luôn phải sạch.
- Ngoài phạm vi: compaction, bloom filter, quét ngược, đổi định dạng file, sửa skip list sang atomic.

## Quyết định thiết kế

1. **API:** `db.NewIterator(start, end)` quét `[start, end)`; `nil` nghĩa là không chặn đầu đó.
2. **Snapshot:** iterator ghi nhớ `lastSeq` cùng danh sách nguồn (`mem`, `imm`, các table) tại lúc tạo. Flush sau đó không ảnh hưởng, vì iterator vẫn giữ con trỏ tới memtable cũ.
3. **Concurrency:** mỗi lần `Next` giữ `db.mu.RLock`, giống `Get`. Giữa hai lần `Next` không giữ khóa nào. Nhờ vậy `Close` phải đợi `Next` đang chạy xong rồi mới đóng file, và writer không thể chèn liên tục làm một lần `Next` chạy mãi. Đổi lại, writer phải đợi trong một bước `Next`; bước đó có thể dài nếu phải bỏ qua rất nhiều tombstone.
4. **Skip list:** không cần sửa. `memtable.Iterator` đã khóa ở từng bước từ Phase 1.

## Review Focus

1. Đọc một nguồn bị lỗi giữa chừng: `Err` phải báo lỗi. Âm thầm bỏ nguồn đó sẽ làm thiếu key hoặc làm sống lại key đã xóa. (Task 2, 3, 4)
2. Ghi trong lúc đang quét, kể cả ngay trong thân vòng lặp: không nhìn thấy, không deadlock, vòng quét phải kết thúc. (Task 4)
3. Flush và rotation xảy ra giữa lúc quét: kết quả không đổi. (Task 4)
4. `db.Close` khi iterator còn mở: `Next` trả `false`, `Err` là `ErrClosed`, không panic. (Task 4)
5. Biên kỳ lạ: `start >= end`, `end` rỗng nhưng không nil, key là tiền tố của nhau, caller sửa `start`/`end` sau khi tạo. (Task 4)

## File Structure

```
internal/memtable/memtable.go        // MODIFY: Iterator.Seek, Iterator.Err
internal/sstable/iterator.go         // iterate over the blocks of one table
internal/sstable/iterator_test.go
internal/sstable/fuzz_test.go        // MODIFY: FuzzOpen also iterates
internal/iterator/merge.go           // the interface and the heap merge
internal/iterator/merge_test.go
iterator.go                          // public Iterator: range, snapshot, filtering
iterator_test.go
model_scan_test.go                   // random operations checked against a map
docs/superpowers/specs/...-design.md // MODIFY: record Phase 4 decisions
```

---

### Task 1: Seek cho memtable

**Files:** Modify `internal/memtable/memtable.go`; Test `internal/memtable/memtable_test.go`.

**Interfaces:**
- Produces: `func (it *Iterator) Seek(key []byte, seq uint64)` — đứng ở entry đầu tiên không nhỏ hơn `(key, seq)`; `func (it *Iterator) Err() error` — luôn `nil`.

- [ ] **Step 1: Viết test thất bại**

```go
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
```

- [ ] **Step 2:** `go test ./internal/memtable` → FAIL (`it.Seek undefined`).
- [ ] **Step 3:** Cài `Seek` bằng `skipList.findGE` dưới `m.mu.RLock`, và `Err`.
- [ ] **Step 4:** `go test -race ./internal/memtable` → PASS.
- [ ] **Step 5:** `git add internal/memtable && git commit -m "feat(memtable): seek to a key and sequence"`

### Task 2: Iterator cho SSTable

**Files:** Create `internal/sstable/iterator.go`, `iterator_test.go`; Modify `fuzz_test.go`.

**Interfaces:**
- Consumes: `Reader.index`, `Reader.readBlock`, `decodeEntry`.
- Produces: `func (r *Reader) NewIterator() *Iterator` với `Seek(key []byte, seq uint64)`, `Next()`, `Valid() bool`, `Key() []byte`, `Seq() uint64`, `Kind() ikey.Kind`, `Value() []byte`, `Err() error`. Chưa `Seek` thì không `Valid`. Lỗi là sticky: sau lỗi, iterator không bao giờ `Valid` lại. Không an toàn khi nhiều goroutine dùng chung một iterator; nhiều iterator trên cùng `Reader` thì được.

- [ ] **Step 1: Viết test thất bại** (`iterator_test.go`)

```go
// drain collects entries from the iterator's current position to the end.
func drain(it *Iterator) []entry {
	var got []entry
	for ; it.Valid(); it.Next() {
		got = append(got, entry{key: it.Key(), seq: it.Seq(), kind: it.Kind(), value: it.Value()})
	}
	return got
}

func assertEntries(t *testing.T, got, want []entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if !bytes.Equal(g.key, w.key) || g.seq != w.seq || g.kind != w.kind || !bytes.Equal(g.value, w.value) {
			t.Fatalf("entry %d = %q/%d, want %q/%d", i, g.key, g.seq, w.key, w.seq)
		}
	}
}

func TestIteratorReadsEverything(t *testing.T) {
	entries := genEntries(500) // many data blocks
	it := newTable(t, entries).NewIterator()
	if it.Valid() {
		t.Fatal("Valid before Seek")
	}
	it.Seek(nil, ^uint64(0))
	assertEntries(t, drain(it), entries)
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestIteratorSeek(t *testing.T) {
	entries := genEntries(500)
	it := newTable(t, entries).NewIterator()

	// Every stored position, including the first and last of each block.
	for i, e := range entries {
		it.Seek(e.key, e.seq)
		if !it.Valid() || !bytes.Equal(it.Key(), e.key) || it.Seq() != e.seq {
			t.Fatalf("Seek to entry %d landed elsewhere", i)
		}
	}
	// A key between two stored ones, then read to the end.
	it.Seek([]byte("key00001"), ^uint64(0))
	first := sort.Search(len(entries), func(i int) bool { return string(entries[i].key) > "key00001" })
	assertEntries(t, drain(it), entries[first:])

	it.Seek([]byte("zzz"), ^uint64(0))
	if it.Valid() || it.Err() != nil {
		t.Fatalf("past the end: Valid = %v, Err = %v", it.Valid(), it.Err())
	}
}

func TestIteratorReportsCorruptBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "table.sst")
	entries := paddedEntries(12, 1000) // about three data blocks
	writeTable(t, path, entries)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[6000] ^= 0xFF // inside the second data block
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	it := openTable(t, path).NewIterator()
	it.Seek(nil, ^uint64(0))
	got := drain(it)
	if !errors.Is(it.Err(), ErrCorrupt) {
		t.Fatalf("Err = %v, want ErrCorrupt", it.Err())
	}
	if len(got) == 0 || len(got) >= len(entries) {
		t.Fatalf("got %d entries, want only those before the damaged block", len(got))
	}
	assertEntries(t, got, entries[:len(got)])

	it.Seek(nil, ^uint64(0)) // the error is sticky
	if it.Valid() {
		t.Fatal("Valid again after an error")
	}
}
```

- [ ] **Step 2:** `go test ./internal/sstable -run Iterator` → FAIL (`NewIterator undefined`).
- [ ] **Step 3:** Cài `Iterator`. Giữ chỉ số block hiện tại và phần chưa decode của block. `Seek` dùng `sort.Search` trên index như `Get`; `Next` hết block thì đọc block kế. Block không có entry, hoặc block mà index hứa có entry `>=` đích nhưng không có, là `ErrCorrupt`.
- [ ] **Step 4:** Thêm vào `check` trong `FuzzOpen`: với `key`, chạy `Seek` rồi `Next` đến hết; không panic, `Err()` phải là `nil` hoặc `ErrCorrupt`.
- [ ] **Step 5:** `go test -race ./internal/sstable` → PASS; `go test ./internal/sstable -run '^$' -fuzz FuzzOpen -fuzztime 30s` → không lỗi.
- [ ] **Step 6:** `git add internal/sstable && git commit -m "feat(sstable): iterate over a table"`

### Task 3: Merging iterator

**Files:** Create `internal/iterator/merge.go`, `merge_test.go`.

**Interfaces:**
- Consumes: hai iterator ở Task 1 và 2 (thỏa interface, không cần import package này).
- Produces:

```go
// Iterator walks entries in ikey.Compare order.
type Iterator interface {
	Seek(key []byte, seq uint64)
	Next()
	Valid() bool
	Key() []byte
	Seq() uint64
	Kind() ikey.Kind
	Value() []byte
	Err() error
}

func NewMerging(children ...Iterator) *Merging // *Merging implements Iterator
```

`Merging` trả **mọi** entry của mọi nguồn theo thứ tự, không lọc. Nguồn nào có `Err() != nil` thì cả `Merging` không còn `Valid` và `Err` trả lỗi đó.

- [ ] **Step 1: Viết test thất bại** (`merge_test.go`). Nguồn giả là một slice:

```go
type item struct {
	key string
	seq uint64
}

// fake is a sorted in-memory source. If failAt >= 0, reaching that index
// puts it into the failed state.
type fake struct {
	items  []item
	pos    int
	failAt int
	err    error
}

var errBroken = errors.New("broken source")

func source(items ...item) *fake { return &fake{items: items, pos: len(items), failAt: -1} }

func (f *fake) check() {
	if f.failAt >= 0 && f.pos >= f.failAt {
		f.err = errBroken
	}
}
func (f *fake) Seek(key []byte, seq uint64) {
	for f.pos = 0; f.pos < len(f.items); f.pos++ {
		if ikey.Compare([]byte(f.items[f.pos].key), f.items[f.pos].seq, key, seq) >= 0 {
			break
		}
	}
	f.check()
}
func (f *fake) Next()           { f.pos++; f.check() }
func (f *fake) Valid() bool     { return f.err == nil && f.pos < len(f.items) }
func (f *fake) Key() []byte     { return []byte(f.items[f.pos].key) }
func (f *fake) Seq() uint64     { return f.items[f.pos].seq }
func (f *fake) Kind() ikey.Kind { return ikey.KindPut }
func (f *fake) Value() []byte   { return nil }
func (f *fake) Err() error      { return f.err }

func drain(m *Merging) []item {
	var got []item
	for ; m.Valid(); m.Next() {
		got = append(got, item{string(m.Key()), m.Seq()})
	}
	return got
}

func TestMergingOrder(t *testing.T) {
	m := NewMerging(
		source(item{"b", 7}, item{"d", 8}),
		source(item{"a", 1}, item{"b", 2}, item{"c", 3}),
		source(), // empty
		source(item{"a", 5}),
	)
	m.Seek(nil, ^uint64(0))
	want := []item{{"a", 5}, {"a", 1}, {"b", 7}, {"b", 2}, {"c", 3}, {"d", 8}}
	if got := drain(m); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	m.Seek([]byte("b"), 2) // seeking again, backwards or forwards, must work
	if got := drain(m); !slices.Equal(got, want[3:]) {
		t.Fatalf("after Seek(b, 2): got %v, want %v", got, want[3:])
	}
}

func TestMergingNoSources(t *testing.T) {
	m := NewMerging()
	m.Seek(nil, ^uint64(0))
	if m.Valid() || m.Err() != nil {
		t.Fatalf("Valid = %v, Err = %v", m.Valid(), m.Err())
	}
}

func TestMergingStopsOnSourceError(t *testing.T) {
	for failAt := 0; failAt <= 1; failAt++ { // fails on Seek, then on Next
		bad := source(item{"a", 2}, item{"c", 3})
		bad.failAt = failAt
		m := NewMerging(bad, source(item{"a", 1}, item{"b", 4}))
		m.Seek(nil, ^uint64(0))
		got := drain(m)
		if !errors.Is(m.Err(), errBroken) {
			t.Fatalf("failAt %d: Err = %v", failAt, m.Err())
		}
		// Nothing that sorts after the failure point may be returned.
		if len(got) > failAt {
			t.Fatalf("failAt %d: returned %v after the source failed", failAt, got)
		}
	}
}
```

- [ ] **Step 2:** `go test ./internal/iterator` → FAIL (`undefined: NewMerging`).
- [ ] **Step 3:** Cài `Merging` bằng `container/heap` trên các nguồn đang `Valid`, so sánh bằng `ikey.Compare`. `Next` gọi `Next` của nguồn ở đỉnh, rồi `heap.Fix` hoặc `heap.Pop`.
- [ ] **Step 4:** `go test -race ./internal/iterator` → PASS.
- [ ] **Step 5:** `git add internal/iterator && git commit -m "feat(iterator): merge sorted sources with a heap"`

### Task 4: Iterator công khai

**Files:** Create `iterator.go`, `iterator_test.go`.

**Interfaces:**
- Consumes: `iterator.NewMerging`, `memtable.(*Memtable).NewIterator`, `sstable.(*Reader).NewIterator`.
- Produces:

```go
func (db *DB) NewIterator(start, end []byte) (*Iterator, error) // ErrClosed after Close

func (it *Iterator) Next() bool     // the first call moves to the first entry
func (it *Iterator) Key() []byte    // private copy; nil unless Next returned true
func (it *Iterator) Value() []byte  // private copy; nil unless Next returned true
func (it *Iterator) Err() error
func (it *Iterator) Close() error   // returns Err(); calling it again is fine
```

Sau `Close`, `Next` trả `false`. Iterator không an toàn khi nhiều goroutine dùng chung.

- [ ] **Step 1: Viết test thất bại** (`iterator_test.go`)

```go
// drainScan returns "key=value" for the rest of the iterator.
func drainScan(it *Iterator) []string {
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	return got
}

func newIter(t *testing.T, db *DB, start, end []byte) *Iterator {
	t.Helper()
	it, err := db.NewIterator(start, end)
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	t.Cleanup(func() { it.Close() })
	return it
}

func assertScan(t *testing.T, it *Iterator, want ...string) {
	t.Helper()
	got := drainScan(it)
	if err := it.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("scan = %q, want %q", got, want)
	}
}

// layeredDB spreads versions over two tables and the memtable. Each reopen
// turns the log into a table.
func layeredDB(t *testing.T) *DB {
	t.Helper()
	dir := t.TempDir()
	reopen := func(db *DB) *DB {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		return mustOpen(t, dir, nil)
	}
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "a1")
	mustPut(t, db, "b", "b1")
	mustPut(t, db, "c", "c1")
	db = reopen(db)
	mustPut(t, db, "b", "b2")
	mustPut(t, db, "d", "d1")
	if err := db.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}
	db = reopen(db)
	mustPut(t, db, "a", "a2")
	mustPut(t, db, "e", "")
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestScanAcrossLayers(t *testing.T) {
	db := layeredDB(t)
	assertScan(t, newIter(t, db, nil, nil), "a=a2", "d=d1", "e=")
}

func TestScanBounds(t *testing.T) {
	db := mustOpen(t, t.TempDir(), nil)
	for _, k := range []string{"a", "ab", "b", "c"} {
		mustPut(t, db, k, "v")
	}
	b := func(s string) []byte { return []byte(s) }
	tests := []struct {
		name       string
		start, end []byte
		want       []string
	}{
		{"all", nil, nil, []string{"a=v", "ab=v", "b=v", "c=v"}},
		{"end is exclusive", b("a"), b("b"), []string{"a=v", "ab=v"}},
		{"prefix key as end", b("a"), b("ab"), []string{"a=v"}},
		{"start between keys", b("aa"), nil, []string{"ab=v", "b=v", "c=v"}},
		{"empty start", b(""), b("ab"), []string{"a=v"}},
		{"empty end", nil, b(""), nil},
		{"start equals end", b("b"), b("b"), nil},
		{"start after end", b("c"), b("a"), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertScan(t, newIter(t, db, tt.start, tt.end), tt.want...)
		})
	}

	start, end := b("ab"), b("c")
	it := newIter(t, db, start, end)
	start[0], end[0] = 'z', 'z' // the iterator must have its own copies
	assertScan(t, it, "ab=v", "b=v")
}

func TestScanIsASnapshot(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	mustPut(t, db, "a", "newer")
	mustPut(t, db, "bb", "newer")
	if err := db.Delete([]byte("d")); err != nil {
		t.Fatal(err)
	}
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
		mustPut(t, db, string(it.Key())+"x", "written inside the loop") // no deadlock
	}
	if want := []string{"a=a2", "d=d1", "e="}; it.Err() != nil || !slices.Equal(got, want) {
		t.Fatalf("scan = %q, %v; want %q", got, it.Err(), want)
	}
}

func TestScanSurvivesFlush(t *testing.T) {
	db := mustOpen(t, t.TempDir(), flushOpts(2<<10))
	var want []string
	for i := 0; i < 200; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), "v")
		want = append(want, fmt.Sprintf("key%03d=v", i))
	}
	it := newIter(t, db, nil, nil)
	var got []string
	for i := 0; i < 50 && it.Next(); i++ {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	padUntilTables(t, db, tableCount(db)+3, "zz") // rotate and flush several times
	got = append(got, drainScan(it)...)
	if it.Err() != nil || !slices.Equal(got, want) {
		t.Fatalf("got %d entries, %v; want %d", len(got), it.Err(), len(want))
	}
}

func TestScanEndsWhileWriterAppends(t *testing.T) {
	db := mustOpen(t, t.TempDir(), flushOpts(4<<10))
	for i := 0; i < 100; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), "v")
	}
	it := newIter(t, db, nil, nil)

	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := db.Put([]byte(fmt.Sprintf("new%08d", i)), []byte("v")); err != nil {
				done <- err
				return
			}
		}
	}()
	var n int
	withTimeout(t, "scan", func() { n = len(drainScan(it)) })
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n != 100 || it.Err() != nil {
		t.Fatalf("scanned %d entries, %v; want 100", n, it.Err())
	}
}

func TestScanIncludesMemtableWhoseFlushFailed(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, tableName(1)), 0o755); err != nil {
		t.Fatal(err)
	}
	db := mustOpen(t, dir, flushOpts(1<<10))
	var want []string
	var putErr error
	for i := 0; i < 20000 && putErr == nil; i++ {
		key := fmt.Sprintf("key%05d", i)
		if putErr = db.Put([]byte(key), []byte("v")); putErr == nil {
			want = append(want, key+"=v")
		}
	}
	if putErr == nil {
		t.Fatal("Put never reported the failed flush")
	}
	assertScan(t, newIter(t, db, nil, nil), want...)
}

// A damaged newer table hides a delete. Returning the older value instead of
// an error would bring the key back to life.
func TestScanReportsCorruptTable(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "a", "old")
	db.Close()
	db = mustOpen(t, dir, nil)
	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	db.Close()
	mustOpen(t, dir, nil).Close() // flush the delete into the second table

	tables := tablesOnDisk(t, dir)
	flipByte(t, filepath.Join(dir, tableName(tables[len(tables)-1])), 0)

	it := newIter(t, mustOpen(t, dir, nil), nil, nil)
	if got := drainScan(it); len(got) != 0 {
		t.Fatalf("scan returned %q from a damaged database", got)
	}
	if !errors.Is(it.Err(), sstable.ErrCorrupt) || !errors.Is(it.Close(), sstable.ErrCorrupt) {
		t.Fatalf("Err = %v, want ErrCorrupt", it.Err())
	}
}

func TestIteratorAfterClose(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	if !it.Next() {
		t.Fatal("no first entry")
	}
	withTimeout(t, "Close", func() { db.Close() }) // an open iterator must not block Close
	if it.Next() || !errors.Is(it.Err(), ErrClosed) {
		t.Fatalf("Next after db.Close: Err = %v, want ErrClosed", it.Err())
	}
	if it.Key() != nil || it.Value() != nil {
		t.Fatal("Key or Value still set")
	}
	if _, err := db.NewIterator(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewIterator = %v, want ErrClosed", err)
	}
}

func TestIteratorClose(t *testing.T) {
	db := layeredDB(t)
	it := newIter(t, db, nil, nil)
	if !it.Next() {
		t.Fatal("no first entry")
	}
	key, value := it.Key(), it.Value()
	value[0] = 'X' // the caller's copy
	it.Next()
	if string(key) != "a" {
		t.Fatalf("an earlier key changed to %q", key)
	}
	mustGet(t, db, "a", "a2")
	if it.Close() != nil || it.Close() != nil || it.Next() {
		t.Fatal("Close must be repeatable and end the iteration")
	}
}
```

- [ ] **Step 2:** `go test . -run 'Scan|Iterator'` → FAIL (`db.NewIterator undefined`).
- [ ] **Step 3:** Cài `iterator.go`. `NewIterator` copy `start`/`end` bằng `bytes.Clone` (giữ phân biệt nil và rỗng), và lấy nguồn theo thứ tự `mem`, `imm`, `tables` dưới `db.mu.RLock`, không đọc đĩa. `Next` giữ `db.mu.RLock` suốt bước; lần đầu gọi `Seek(start, snapshot)`; sau đó lặp:

```
while merged.Valid():
    if end != nil and merged.Key() >= end:  stop
    if merged.Seq() > snapshot:             skip      // written after the iterator was created
    if merged.Key() == lastDecidedKey:      skip      // an older version
    lastDecidedKey = copy of merged.Key()             // the newest visible version decides
    if merged.Kind() == KindDelete:         skip
    copy key and value, advance, return true
return false; if merged.Err() != nil, keep it wrapped as "lsmstore: read table: %w"
```

- [ ] **Step 4:** `go test -race ./...` → PASS.
- [ ] **Step 5:** `git add iterator.go iterator_test.go && git commit -m "feat: range scan with a snapshot iterator"`

### Task 5: So với mô hình chuẩn và ghi lại quyết định

**Files:** Create `model_scan_test.go`; Modify spec mục 10.

**Interfaces:**
- Consumes: `newIter`, `drainScan` (Task 4).

- [ ] **Step 1: Viết test.** `TestModelScan`: seed cố định, 10000 thao tác Put/Delete trên 200 key, `flushOpts(4<<10)`, đóng và mở lại mỗi 1000 thao tác. Cứ 100 thao tác:

```go
start, end := randomBound(), randomBound() // nil with probability 1/4, else a random key
it := newIter(t, db, start, end)
want := expected(model, start, end)        // sorted "key=value" of the model in [start, end)
applyRandomOps(50)                         // the iterator must not see these
assertScan(t, it, want...)
it.Close()
```

Cuối test: `tableCount(db) >= 20`, để chắc chắn đã đọc từ nhiều table.

- [ ] **Step 2:** `go test -race -run ModelScan -count=3 .` → PASS (nếu FAIL, đó là bug thật: sửa theo superpowers:systematic-debugging).
- [ ] **Step 3: Kiểm tra test có bắt lỗi không.** Lần lượt bỏ điều kiện `seq > snapshot`, bỏ điều kiện version cũ, bỏ điều kiện tombstone trong `Next`; mỗi lần `go test . -run 'Scan'` phải FAIL. Khôi phục code.
- [ ] **Step 4:** Thêm vào spec mục 10, dưới Phase 4:
  - *Đã chốt khi làm Phase 4:* `NewIterator(start, end)` quét `[start, end)`, `nil` là không chặn; mỗi `Next` giữ read lock; `Key`/`Value` là bản copy.
  - **Phase 5 phải xem lại:** compaction không được bỏ version mà một snapshot đang mở còn thấy, và không được đóng hay xóa table mà iterator đang đọc.
- [ ] **Step 5:** `go vet ./... && gofmt -l . && go test -race ./...` → sạch.
- [ ] **Step 6:** `git add model_scan_test.go docs && git commit -m "test: scans checked against a model"`
