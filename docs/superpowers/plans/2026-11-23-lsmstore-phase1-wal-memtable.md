# LSMStore Phase 1 (WAL + Memtable) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Một DB nhúng chạy được: `Open/Put/Get/Delete/Close` trên một memtable skip list, mọi thao tác ghi đều đi qua WAL, và `Open` lại thì recover đúng từ WAL kể cả khi cuối WAL bị cụt hoặc hỏng.

**Architecture:** `internal/ikey` định nghĩa `Kind` và thứ tự key nội bộ. `internal/memtable` là skip list (một writer, nhiều reader, bảo vệ bằng `sync.RWMutex`). `internal/wal` ghi/replay record có CRC. Package gốc `lsmstore` ghép chúng lại, gán sequence number tăng dần.

**Tech Stack:** Go stdlib only (`testing`, `-race`, `math/rand/v2`, `hash/crc32`, `os`).

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 5 WAL, Memtable; mục 7 kiểm chứng; mục 10 Phase 1).

## Global Constraints

- Chỉ stdlib. Công cụ test của Go (`testing`, fuzz, `-race`) được dùng.
- Go >= 1.22. Tên module: `lsmstore`. Repo root: `~/Documents/Project/Playground/golang-database/`.
- Memtable là skip list; một writer, nhiều reader.
- WAL record: CRC32 + độ dài + payload; replay dừng và cắt ở record hỏng cuối file.
- Sync policy: `SyncAlways` hoặc `SyncInterval`, cấu hình qua `Options`.
- Key nội bộ: `userKey + sequence number (uint64) + kind (Put|Delete)`; sắp xếp userKey tăng dần rồi sequence giảm dần; xóa ghi tombstone.
- `go test -race ./...` luôn phải sạch.
- Ngoài phạm vi phase này: flush ra SSTable, ngưỡng memtable, file LOCK, iterator công khai, compaction, nén, transaction.

## Review Focus

1. WAL bị cụt ở bất kỳ byte nào (kể cả giữa header): `Open` recover đúng phần đầu hợp lệ, và các ghi sau đó vẫn còn sau một lần `Open` nữa (file phải được cắt bỏ phần rác, nếu không record mới nằm sau rác và mất ở lần replay kế tiếp).
2. Trường độ dài trong record bị hỏng và khai báo một số rất lớn: replay không cấp phát bộ nhớ khổng lồ, không panic, coi như hết log.
3. Key rỗng bị từ chối (`ErrEmptyKey`); value rỗng hợp lệ và khác với "đã xóa"; `Put` lại sau `Delete` thấy giá trị mới; `Delete` key không tồn tại không lỗi.
4. Caller sửa slice `key`/`value` sau `Put`, hoặc sửa slice trả về từ `Get`, không làm đổi dữ liệu trong store.
5. Nhiều goroutine `Put/Get` đồng thời không race; dùng DB sau `Close` trả `ErrClosed`; `Close` gọi hai lần không lỗi.

---

## File Structure

```
go.mod
.gitignore
db.go                      // API công khai, Options, lỗi, ghép WAL + memtable, recovery
db_test.go
internal/ikey/ikey.go      // Kind, Compare
internal/ikey/ikey_test.go
internal/memtable/skiplist.go   // skip list thô
internal/memtable/memtable.go   // Memtable, Iterator
internal/memtable/memtable_test.go
internal/wal/wal.go        // Entry, Options, Writer, Replay
internal/wal/wal_test.go
```

## Task 1: Scaffolding và `ikey`

**Files:**
- Create: `go.mod`, `.gitignore`, `internal/ikey/ikey.go`
- Test: `internal/ikey/ikey_test.go`

**Interfaces:**
- Produces:
  - `type Kind uint8` với `KindDelete Kind = 0`, `KindPut Kind = 1`
  - `func Compare(aUser []byte, aSeq uint64, bUser []byte, bSeq uint64) int` — userKey tăng dần (`bytes.Compare`), cùng userKey thì seq **giảm** dần; trả -1/0/1.

- [ ] **Step 1: Khởi tạo repo.** Trong repo root chạy `git init`, `go mod init lsmstore`, ghi `go 1.22` trong `go.mod`; `.gitignore` chứa `*.test`, `*.out`, `/tmp/`.
- [ ] **Step 2: Viết test thất bại** `TestCompare` (bảng): `("a",1)` vs `("b",1)` = -1; `("a",5)` vs `("a",3)` = -1 (seq lớn hơn đứng trước); `("a",3)` vs `("a",5)` = 1; `("a",3)` vs `("a",3)` = 0; `("a",1)` vs `("ab",1)` = -1; key rỗng `("",1)` vs `("a",1)` = -1.
- [ ] **Step 3: Chạy** `go test ./internal/ikey/ -run TestCompare -v`. Expected: FAIL (build lỗi, chưa có `Compare`).
- [ ] **Step 4: Cài `Kind`, hằng số và `Compare`** trong `internal/ikey/ikey.go`.
- [ ] **Step 5: Chạy lại.** Expected: PASS.
- [ ] **Step 6: Commit** `git add -A && git commit -m "chore: scaffold module and ikey ordering"`.

## Task 2: Memtable (skip list)

**Files:**
- Create: `internal/memtable/skiplist.go`, `internal/memtable/memtable.go`
- Test: `internal/memtable/memtable_test.go`

**Interfaces:**
- Consumes: `ikey.Kind`, `ikey.Compare`.
- Produces:
  - `func New() *Memtable`
  - `func (m *Memtable) Put(seq uint64, kind ikey.Kind, key, value []byte)` — sao chép `key` và `value` trước khi lưu.
  - `func (m *Memtable) Get(key []byte, snapshotSeq uint64) (value []byte, kind ikey.Kind, ok bool)` — entry mới nhất của `key` có `seq <= snapshotSeq`; slice trả về thuộc memtable, caller không được sửa.
  - `func (m *Memtable) ApproximateSize() int` — tổng `len(key)+len(value)+40` mỗi entry.
  - `func (m *Memtable) NewIterator() *Iterator` với `SeekToFirst()`, `Next()`, `Valid() bool`, `Key() []byte`, `Seq() uint64`, `Kind() ikey.Kind`, `Value() []byte` (Phase 2 dùng để flush). Duyệt theo thứ tự `ikey.Compare`; mỗi bước `Next` lấy `RLock`.

- [ ] **Step 1: Viết test thất bại** trong `memtable_test.go`:
  - `TestGetNewestVisible`: put `("k","v1",seq1)`, `("k","v2",seq2)`; `Get("k", 2)` = `v2`; `Get("k", 1)` = `v1`; `Get("k", 0)` ok=false.
  - `TestTombstone`: put seq1 Put, seq2 Delete; `Get("k", 2)` trả `kind == KindDelete`, ok=true.
  - `TestIteratorOrder`: chèn 1000 entry ngẫu nhiên (key ngắn, seq tăng dần) rồi duyệt; mỗi cặp liên tiếp thỏa `ikey.Compare(prev, cur) < 0`, và số entry duyệt được bằng 1000.
  - `TestCopiesInput`: sửa slice key/value gốc sau `Put`; `Get` vẫn trả giá trị cũ.
  - `TestApproximateSizeGrows`: size tăng sau mỗi `Put`.
  - `TestConcurrentReadersOneWriter`: một goroutine `Put` 5000 entry, 4 goroutine `Get`/duyệt iterator đồng thời; chạy với `-race`.
- [ ] **Step 2: Chạy** `go test ./internal/memtable/ -v`. Expected: FAIL (build lỗi).
- [ ] **Step 3: Cài skip list** trong `skiplist.go`: node giữ `key, seq, kind, value` và mảng `next`; chiều cao tối đa 12, xác suất lên tầng 1/4, chọn tầng bằng `math/rand/v2`; chèn và tìm bằng `ikey.Compare`.
- [ ] **Step 4: Cài `Memtable`** trong `memtable.go` bọc skip list bằng `sync.RWMutex` (`Put` giữ `Lock`, `Get`/iterator giữ `RLock`). `Get` tìm entry đầu tiên không nhỏ hơn `(key, snapshotSeq)` theo thứ tự nội bộ, rồi kiểm tra cùng `key`.
- [ ] **Step 5: Chạy** `go test -race ./internal/memtable/ -v`. Expected: PASS, không có cảnh báo race.
- [ ] **Step 6: Commit** `git add -A && git commit -m "feat(memtable): skip list memtable with iterator"`.

## Task 3: WAL

**Files:**
- Create: `internal/wal/wal.go`
- Test: `internal/wal/wal_test.go`

**Interfaces:**
- Consumes: `ikey.Kind`.
- Produces:
  - `type Entry struct { Seq uint64; Kind ikey.Kind; Key, Value []byte }`
  - `type Options struct { SyncAlways bool; SyncInterval time.Duration }` — `SyncAlways` fsync mỗi `Append`; nếu không và `SyncInterval > 0` thì goroutine nền fsync theo chu kỳ; cả hai bằng không thì chỉ sync khi `Close`.
  - `func Open(path string, opts Options) (*Writer, error)` — tạo hoặc mở ở chế độ append.
  - `func (w *Writer) Append(e Entry) error` — an toàn khi gọi đồng thời; mỗi record gồm `crc32 (4 byte, Castagnoli, tính trên 4 byte độ dài + payload) | độ dài payload (4 byte little-endian) | payload`. Payload: `kind (1 byte) | seq (uvarint) | độ dài key (uvarint) | key | value`.
  - `func (w *Writer) Sync() error`, `func (w *Writer) Close() error` (dừng goroutine nền, sync, đóng file; gọi lần hai không lỗi).
  - `func Replay(path string, fn func(Entry) error) (validBytes int64, err error)` — đọc từ đầu file, gọi `fn` theo thứ tự; dừng ở record đầu tiên bị cụt, sai CRC, hoặc có độ dài vượt quá số byte còn lại của file; `validBytes` là offset ngay sau record hợp lệ cuối. Chỉ trả `err` khi lỗi I/O hoặc `fn` trả lỗi. File không tồn tại trả `validBytes = 0`, `err = nil`.

- [ ] **Step 1: Viết test thất bại** trong `wal_test.go`:
  - `TestAppendReplayRoundTrip`: ghi 100 entry (cả Put và Delete, value rỗng, key nhiều độ dài), `Close`, `Replay` trả đúng chuỗi entry và `validBytes` bằng kích thước file.
  - `TestReplayTruncatedAtEveryOffset`: ghi 20 entry, với mỗi `n` từ 0 tới kích thước file, chép `n` byte đầu sang file mới rồi `Replay`; phải không lỗi, entry nhận được là một **tiền tố** của chuỗi gốc, và `validBytes <= n`.
  - `TestReplayStopsOnCorruptCRC`: lật một byte trong payload của record thứ 5; chỉ nhận 4 entry đầu, `validBytes` bằng offset cuối record thứ 4.
  - `TestReplayHugeLength`: ghi tay một record có trường độ dài `0xFFFFFFFF` ở cuối file nhỏ; `Replay` không panic, không cấp phát lớn (kiểm bằng `testing.AllocsPerRun` hoặc đo `runtime.MemStats` dưới ngưỡng 1MB), trả các entry hợp lệ trước đó.
  - `TestReplayMissingFile`: trả `0, nil`.
  - `TestSyncModes`: mỗi chế độ (`SyncAlways`, `SyncInterval: 10ms`, không sync) ghi được và `Close` hai lần không lỗi.
  - `TestConcurrentAppend`: 8 goroutine mỗi goroutine 200 `Append`; `Replay` thấy đủ 1600 entry nguyên vẹn; chạy với `-race`.
- [ ] **Step 2: Chạy** `go test ./internal/wal/ -v`. Expected: FAIL (build lỗi).
- [ ] **Step 3: Cài `Writer`** trong `wal.go`: mutex bảo vệ ghi; mỗi `Append` mã hóa cả record vào một buffer rồi `Write` một lần.
- [ ] **Step 4: Cài `Replay`**: lấy kích thước file bằng `Stat`, đọc qua `bufio.Reader`; trước khi cấp phát payload kiểm tra `độ dài <= số byte còn lại`.
- [ ] **Step 5: Chạy** `go test -race ./internal/wal/ -v`. Expected: PASS.
- [ ] **Step 6: Commit** `git add -A && git commit -m "feat(wal): checksummed append-only log with tolerant replay"`.

## Task 4: DB (`Open/Put/Get/Delete/Close` và recovery)

**Files:**
- Create: `db.go`
- Test: `db_test.go`

**Interfaces:**
- Consumes: `memtable.New/Put/Get`, `wal.Open/Append/Replay`, `ikey.Kind`.
- Produces (package `lsmstore`):
  - `type SyncPolicy int` với `SyncAlways SyncPolicy = iota` và `SyncInterval`
  - `type Options struct { SyncPolicy SyncPolicy; SyncInterval time.Duration }` — `SyncInterval` bằng 0 thì mặc định 100ms khi chọn `SyncInterval`; `Open` nhận `nil` nghĩa là mặc định (`SyncAlways`).
  - `var ErrNotFound, ErrEmptyKey, ErrClosed error`
  - `func Open(dir string, opts *Options) (*DB, error)`
  - `func (db *DB) Put(key, value []byte) error`
  - `func (db *DB) Get(key []byte) ([]byte, error)` — trả bản sao; key không có hoặc đã xóa trả `ErrNotFound`; value rỗng trả `[]byte{}` khác nil.
  - `func (db *DB) Delete(key []byte) error`
  - `func (db *DB) Close() error`

- [ ] **Step 1: Viết test thất bại** trong `db_test.go` (mỗi test dùng `t.TempDir()`):
  - `TestPutGetDelete`: put rồi get; overwrite; delete rồi `Get` = `ErrNotFound`; `Put` lại sau `Delete` thấy giá trị mới; `Delete` key chưa có không lỗi.
  - `TestEmptyKeyRejected`: `Put/Get/Delete` với key `nil` và `[]byte{}` đều trả `ErrEmptyKey`.
  - `TestEmptyValueIsNotDeleted`: put value `[]byte{}`, `Get` trả slice độ dài 0, không lỗi.
  - `TestInputAndOutputAreCopied`: sửa `key`/`value` sau `Put`, sửa slice nhận từ `Get`; `Get` lần sau vẫn đúng.
  - `TestReopenRecovers`: ghi 500 key (có overwrite và delete), `Close`, `Open` lại, mọi `Get` khớp mô hình `map`.
  - `TestSequenceContinuesAfterReopen`: sau reopen, `Put` ghi đè một key cũ rồi reopen lần nữa; giá trị mới thắng (sequence không bị reset về 0).
  - `TestTornTailThenWriteSurvives`: ghi 10 key, `Close`; cắt file WAL bớt 3 byte; `Open` được và key 1..9 còn nguyên; `Put` một key mới; `Close`, `Open` lại; key mới vẫn còn.
  - `TestUseAfterClose`: mọi thao tác sau `Close` trả `ErrClosed`; `Close` lần hai trả nil.
  - `TestConcurrentPutGet`: 8 goroutine `Put`/`Get` trên các key không giao nhau, kiểm cuối cùng đủ dữ liệu; chạy với `-race`.
  - `TestOpenCreatesDir`: `Open` trên đường dẫn thư mục chưa tồn tại tạo thư mục.
- [ ] **Step 2: Chạy** `go test . -v`. Expected: FAIL (build lỗi).
- [ ] **Step 3: Cài `Open`**: `MkdirAll(dir)`; `wal.Replay(dir/wal.log)` đổ vào memtable mới và đặt `lastSeq` bằng seq lớn nhất đã thấy; nếu `validBytes` nhỏ hơn kích thước file thì `os.Truncate` tới `validBytes` **trước khi** mở `wal.Writer`; ánh xạ `Options` sang `wal.Options` (`SyncAlways` → `SyncAlways: true`).
- [ ] **Step 4: Cài `Put/Get/Delete/Close`**: một `sync.RWMutex` cấp DB; `Put`/`Delete` giữ `Lock`, tăng `lastSeq`, `Append` vào WAL **trước**, rồi mới ghi memtable (WAL lỗi thì không đổi memtable); `Get` giữ `RLock`, đọc với `snapshotSeq = lastSeq`, và sao chép kết quả. Trạng thái đóng được kiểm trong mọi thao tác.
- [ ] **Step 5: Chạy** `go test -race . -v`. Expected: PASS.
- [ ] **Step 6: Commit** `git add -A && git commit -m "feat: embedded DB with WAL-backed memtable and recovery"`.

## Task 5: Kiểm chứng (model-based, crash, fuzz)

**Files:**
- Test: `model_test.go`, `internal/wal/fuzz_test.go`

**Interfaces:**
- Consumes: API công khai của Task 4 và `wal.Replay`.

- [ ] **Step 1: Viết `TestModelRandomOps`**: với seed cố định (in seed khi fail), chạy 20.000 thao tác ngẫu nhiên (Put/Delete/Get, tập key nhỏ cỡ 200 để có nhiều ghi đè, value độ dài 0..64) song song trên `DB` và `map[string][]byte`; mỗi `Get` so khớp; cứ khoảng 1.000 thao tác thì `Close` và `Open` lại rồi so toàn bộ tập key với mô hình.
- [ ] **Step 2: Viết `TestCrashAtEveryWALOffset`**: ghi 30 thao tác, lưu kích thước file WAL; với mỗi `n` trong `0..size`, chép `n` byte đầu sang thư mục mới, `Open`, rồi kiểm trạng thái bằng đúng kết quả của một **tiền tố** các thao tác (mô hình áp dụng tiền tố dài nhất `k`, trong đó `k` suy ra từ `wal.Replay` trên cùng bản chép); sau đó `Put` thêm một key, `Close`, `Open` lại, key đó vẫn còn.
- [ ] **Step 3: Viết `FuzzReplay`** trong `internal/wal/fuzz_test.go`: ghi các byte ngẫu nhiên thành file rồi gọi `Replay`; không được panic, `validBytes` luôn nằm trong `[0, len]`.
- [ ] **Step 4: Chạy** `go test -race ./... ` và `go test ./internal/wal/ -run xxx -fuzz FuzzReplay -fuzztime 30s`. Expected: toàn bộ PASS, fuzz không tìm ra crash. Nếu có bug, sửa ở task sở hữu code đó và thêm test ghim lại trước khi sửa.
- [ ] **Step 5: Chạy** `go vet ./...` và `gofmt -l .` (không in ra gì).
- [ ] **Step 6: Commit** `git add -A && git commit -m "test: model-based, crash-offset and fuzz verification for phase 1"`.

---

## Self-review

- **Spec coverage:** WAL (CRC + độ dài + payload, replay cắt ở record hỏng, hai sync policy) → Task 3, 4; memtable skip list một writer nhiều reader → Task 2; key nội bộ, tombstone → Task 1, 2; test model, crash, fuzz, `-race` → Task 5. Ngoài phase: ngưỡng memtable 4MB (Phase 2), LOCK (Phase 3).
- **Quyết định do em đề xuất trong plan** (anh xem lại): file WAL tên `wal.log` (Phase 2 sẽ đánh số lại khi xoay file); CRC dùng bảng Castagnoli; replay dừng ở record hỏng đầu tiên kể cả khi sau đó còn record hợp lệ (đúng với spec, nhưng nghĩa là hỏng giữa file làm mất phần sau mà không báo lỗi); key rỗng bị từ chối; `Options.SyncInterval` mặc định 100ms.
- **Nhất quán kiểu và tên:** `Entry`, `Kind`, `Compare`, `Replay`, `Options` dùng cùng một tên ở mọi task.
