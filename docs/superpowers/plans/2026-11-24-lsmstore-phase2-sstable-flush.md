# LSMStore Phase 2 (Flush ra SSTable) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Khi memtable đầy (~4MB), DB xoay WAL, flush memtable bất biến ra file SSTable bằng goroutine nền, rồi xóa WAL cũ; `Get` đọc được dữ liệu từ memtable, immutable memtable và các SSTable, kể cả sau `Close`/`Open` và sau crash giữa lúc flush.

**Architecture:** `internal/sstable` là file bất biến gồm data block (~4KB), index block, footer; mỗi block có CRC. Package gốc đánh số file (`NNNNNN.log`, `NNNNNN.sst`), flush qua file tạm rồi `rename`, và `Open` luôn ghi phần WAL còn sót ra một SSTable (recovery flush) để không bao giờ ghi tiếp vào WAL cũ. Mọi SSTable đều như "L0": `Get` duyệt mới nhất trước; MANIFEST (Phase 3) sẽ thay việc quét thư mục.

**Tech Stack:** Go stdlib only (`testing`, fuzz, `-race`, `os`, `hash/crc32`, `encoding/binary`, `sort`, `sync`).

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 5 Memtable, SSTable; mục 7 kiểm chứng; mục 10 Phase 2). Phase 1: `docs/superpowers/plans/2026-11-23-lsmstore-phase1-wal-memtable.md`.

## Global Constraints

- Chỉ stdlib. Go >= 1.22. Tên module: `lsmstore`. Comment, tên test và thông báo lỗi trong code viết bằng tiếng Anh.
- Data block khoảng 4KB, index block, footer có magic number, checksum mỗi block. Chưa nén.
- Footer đã có trường offset cho filter block, nhưng để trống (0) cho tới Phase 5.
- Ngưỡng memtable mặc định khoảng 4MB, cấu hình qua `Options`.
- Key nội bộ `userKey + seq + kind`, sắp xếp userKey tăng dần rồi seq giảm dần (`ikey.Compare`).
- Get: memtable → immutable memtable → SSTable. Ghi đi qua WAL trước.
- `go test -race ./...` luôn phải sạch.
- Ngoài phạm vi phase này: MANIFEST, file LOCK, level và compaction, bloom filter, iterator công khai, nén.

## Thay đổi so với Phase 1 (phải ghi lại, không đổi âm thầm)

- File WAL `wal.log` đổi thành `NNNNNN.log` (số thứ tự tăng dần, 6 chữ số). Phase 1 đã báo trước việc này.
- Phase 1 cắt phần rác cuối WAL rồi ghi tiếp vào chính file đó. Từ Phase 2, `Open` không bao giờ ghi tiếp vào WAL cũ: replay xong thì flush ra SSTable rồi xóa log, và ghi vào một WAL mới. Hành vi nhìn từ ngoài giữ nguyên (ghi sau recover vẫn còn sau lần `Open` kế tiếp); test Phase 1 chỉ đổi chỗ tìm file WAL.

## Review Focus

1. SSTable bị lật một byte bất kỳ, bị cụt ở độ dài bất kỳ, hoặc handle trong footer/index khai báo kích thước khổng lồ: trả `ErrCorrupt` rõ ràng, không trả dữ liệu sai, không panic, không cấp phát lớn. (Task 2)
2. Key có nhiều version nằm vắt qua ranh giới hai data block; key nhỏ hơn mọi key, lớn hơn mọi key, là tiền tố của key khác; snapshot cũ hơn mọi version. (Task 2)
3. Giá trị lớn hơn một block (1MB), value rỗng, tombstone nằm ở SSTable mới che value ở SSTable cũ, memtable rỗng (không được tạo SSTable rỗng). (Task 2, 3, 4)
4. Crash giữa lúc flush: còn file `.tmp`; SSTable đã `rename` nhưng WAL chưa xóa; sau recover `lastSeq` phải lớn hơn seq lớn nhất trong SSTable, nếu không ghi mới bị coi là cũ hơn. (Task 3, 5)
5. Ghi và đọc đồng thời trong lúc flush nền: không mất ghi, không có khoảng hở key biến mất (đã rời memtable nhưng chưa vào SSTable), không race; `Close` giữa lúc đang flush không treo. (Task 4)

---

## File Structure

```
internal/sstable/block.go        // block format: builder, parse, seek, checksum
internal/sstable/block_test.go
internal/sstable/sstable.go      // Writer, Reader, footer, index
internal/sstable/sstable_test.go
internal/sstable/fuzz_test.go
files.go                         // file naming, scanDir, writeSSTable (flush one memtable)
files_test.go
db.go                            // MODIFY: numbered WAL, recovery flush, read path, rotation, flusher
db_test.go, model_test.go        // MODIFY
crash_test.go                    // leftover-file recovery scenarios
```

## Task 1: Block format

**Files:**
- Create: `internal/sstable/block.go`
- Test: `internal/sstable/block_test.go`

**Interfaces:**
- Produces (package `sstable`):
  - `var ErrCorrupt error`
  - `type entry struct { key []byte; seq uint64; kind ikey.Kind; value []byte }`
  - `type blockBuilder struct{...}` với `add(key []byte, seq uint64, kind ikey.Kind, value []byte)`, `size() int` (số byte nội dung hiện có), `empty() bool`, `finish() []byte` (nội dung + 4 byte CRC32 Castagnoli little-endian ở cuối), `reset()`.
  - `func parseBlock(raw []byte) (block, error)` — kiểm CRC; `raw` ngắn hơn 4 byte hoặc sai CRC trả `ErrCorrupt`.
  - `func (b block) seek(key []byte, seq uint64) (e entry, ok bool, err error)` — entry đầu tiên không nhỏ hơn `(key, seq)` theo `ikey.Compare`; duyệt tuần tự; `ok=false` nếu mọi entry đều nhỏ hơn; nội dung sai định dạng trả `ErrCorrupt`.
- Entry mã hóa: `kind (1 byte) | seq (uvarint) | độ dài key (uvarint) | key | độ dài value (uvarint) | value`.

- [ ] **Step 1: Viết test thất bại** trong `block_test.go`:
  - `TestBlockRoundTrip`: 50 entry tăng dần theo `ikey.Compare` (có Delete, value rỗng); `finish`, `parseBlock`, `seek` đúng `(key, seq)` của từng entry trả về chính entry đó.
  - `TestBlockSeek`: seek giữa hai entry trả entry kế tiếp; seek trước entry đầu trả entry đầu; seek sau entry cuối trả `ok=false`.
  - `TestBlockChecksumDetectsAnyFlip`: lật từng byte của block đã `finish`, `parseBlock` trả `ErrCorrupt`.
  - `TestBlockTooShort`: `raw` dài 0..3 byte trả `ErrCorrupt`.
  - `TestBlockMalformedContents`: nội dung rác nhưng CRC tính đúng (key length khai báo vượt quá block, uvarint cụt): `seek` trả `ErrCorrupt`, không panic.
  - `TestBuilderSizeAndReset`: `size` tăng sau mỗi `add`; sau `reset` thì `empty()`.
- [ ] **Step 2: Chạy** `go test ./internal/sstable/ -v`. Expected: FAIL (build lỗi).
- [ ] **Step 3: Cài `block.go`** theo Interfaces; CRC dùng bảng Castagnoli như WAL.
- [ ] **Step 4: Chạy** `go test -race ./internal/sstable/ -v`. Expected: PASS.
- [ ] **Step 5: Commit** `git add -A && git commit -m "feat(sstable): checksummed block format"`.

## Task 2: SSTable Writer và Reader

**Files:**
- Create: `internal/sstable/sstable.go`
- Test: `internal/sstable/sstable_test.go`

**Interfaces:**
- Consumes: `blockBuilder`, `parseBlock`, `block.seek`, `ErrCorrupt`.
- Produces:
  - `const TargetBlockSize = 4096`
  - `var ErrOutOfOrder, ErrNoEntries error`
  - `func NewWriter(path string) (*Writer, error)` — tạo (hoặc ghi đè) file.
  - `func (w *Writer) Add(key []byte, seq uint64, kind ikey.Kind, value []byte) error` — entry phải lớn hơn hẳn entry trước theo `ikey.Compare`, nếu không `ErrOutOfOrder`; đóng data block khi `size() >= TargetBlockSize` sau một lần `add`; ghi nhớ seq lớn nhất.
  - `func (w *Writer) Finish() error` — ghi block cuối, index block, footer, `fsync`, đóng file; không có entry nào thì `ErrNoEntries`.
  - `func (w *Writer) Abort()` — đóng và xóa file.
  - `func Open(path string) (*Reader, error)` — đọc footer và index vào RAM.
  - `func (r *Reader) Get(key []byte, snapshotSeq uint64) (value []byte, kind ikey.Kind, ok bool, err error)` — entry mới nhất của `key` có `seq <= snapshotSeq`; value là bản sao; an toàn khi gọi đồng thời (dùng `ReadAt`).
  - `func (r *Reader) MaxSeq() uint64`, `func (r *Reader) Close() error`.
- Index block dùng lại block format: mỗi entry có key và seq là internal key cuối của một data block, kind `KindPut`, value là handle (`offset` uvarint, `size` uvarint, `size` gồm cả 4 byte CRC).
- Footer 52 byte little-endian: `indexOffset, indexSize, filterOffset (=0), filterSize (=0), maxSeq` (mỗi trường uint64) `| magic (uint64) | crc32 của 48 byte trước`. `magic = 0x4C534D5353540001`. `maxSeq` nằm trong footer để `Open` DB biết `lastSeq` mà không phải quét file (quyết định của em, xem Self-review).

- [ ] **Step 1: Viết test thất bại** trong `sstable_test.go` (package `sstable`, helper dựng file từ danh sách entry):
  - `TestWriterRejectsOutOfOrder`: `Add` entry bằng hoặc nhỏ hơn entry trước trả `ErrOutOfOrder`; `Finish` khi chưa có entry trả `ErrNoEntries`.
  - `TestRoundTripManyBlocks`: 5000 entry (nhiều key, có Delete, value rỗng); `len(r.index) > 1`; `Get` đúng từng entry; `Get` key không tồn tại (nhỏ hơn mọi key, giữa hai key, lớn hơn mọi key, là tiền tố của một key có thật) trả `ok=false`.
  - `TestVersionsSpanBlocks`: một key có 300 version (seq 1..300, value 100 byte) nên vắt qua nhiều block; `Get(key, s)` với mỗi `s` trong 1..300 trả đúng value của seq `s`; `Get(key, 0)` trả `ok=false`.
  - `TestTombstoneAndSnapshot`: entry Delete trả `kind == KindDelete, ok=true`; snapshot cũ hơn trả bản Put trước đó.
  - `TestLargeValue`: value 1MB làm đúng một block lớn, `Get` trả đủ 1MB.
  - `TestFooter`: `MaxSeq` bằng seq lớn nhất đã `Add`; 8 byte cuối trước CRC của footer là `magic`; trường filter bằng 0.
  - `TestSingleByteFlipIsDetected`: file nhỏ (~vài trăm byte, 2-3 block); với mỗi byte, lật rồi chép ra file mới: hoặc `Open` trả `ErrCorrupt`, hoặc `Open` được và mọi `Get` trả `ErrCorrupt` hoặc đúng giá trị gốc — không bao giờ giá trị khác.
  - `TestTruncatedFile`: cắt file ở mọi độ dài `0..size-1`: `Open` trả `ErrCorrupt` (không panic).
  - `TestHugeHandleRejected`: tự ghi footer có CRC đúng nhưng `indexSize = 1<<40` (và một trường hợp `indexOffset+indexSize` tràn vượt kích thước file): `Open` trả `ErrCorrupt`, tổng cấp phát dưới 1MB (đo `runtime.MemStats.TotalAlloc`).
  - `TestConcurrentGet`: 8 goroutine `Get` đồng thời trên một `Reader`, chạy với `-race`.
- [ ] **Step 2: Chạy** `go test ./internal/sstable/ -v`. Expected: FAIL (build lỗi).
- [ ] **Step 3: Cài `Writer`**: ghi tuần tự qua `bufio.Writer`, theo dõi offset hiện tại; sau mỗi data block đóng, nhớ `(internal key cuối, handle)` cho index.
- [ ] **Step 4: Cài `Reader`**: `Open` kiểm kích thước file, CRC và magic của footer, kiểm `indexOffset+indexSize <= size-footer` (dùng phép trừ, không cộng, để tránh tràn) **trước khi** cấp phát; parse index vào slice; `Get` tìm nhị phân (`sort.Search`) index entry đầu tiên `>= (key, snapshotSeq)`, đọc và `parseBlock` block đó, `seek`, rồi kiểm cùng `key`.
- [ ] **Step 5: Chạy** `go test -race ./internal/sstable/ -v`. Expected: PASS.
- [ ] **Step 6: Commit** `git add -A && git commit -m "feat(sstable): immutable table writer and reader with per-block checksums"`.

## Task 3: Đánh số file, recovery flush, đọc từ SSTable

**Files:**
- Create: `files.go`
- Modify: `db.go`, `db_test.go`, `model_test.go`
- Test: `files_test.go`, `db_test.go`

**Interfaces:**
- Consumes: `sstable.NewWriter/Add/Finish/Abort/Open/Get/MaxSeq/Close`, `memtable.NewIterator`, `wal.Open/Replay`.
- Produces (package `lsmstore`):
  - `func logName(num uint64) string` → `"000007.log"`; `func tableName(num uint64) string` → `"000007.sst"`.
  - `type dirState struct { logs, tables []uint64; tmps []string; maxNum uint64 }` và `func scanDir(dir string) (dirState, error)` — `logs`, `tables` tăng dần; `tmps` là các file `*.tmp`; file lạ bị bỏ qua.
  - `func writeSSTable(dir string, num uint64, mem *memtable.Memtable) error` — ghi `NNNNNN.sst.tmp`, `Finish`, `rename` thành `NNNNNN.sst`, `fsync` thư mục; lỗi thì xóa file tạm.
  - `DB` thêm `tables []*sstable.Reader` (mới nhất trước), `logNum uint64`, `nextNum uint64`. `Get` đọc memtable rồi `tables`; lỗi từ `sstable` được trả nguyên (bọc `%w`).
- Quy tắc `Open`: quét thư mục; xóa `tmps`; xóa mọi log có SSTable cùng số (đã flush xong); mở mọi SSTable còn lại; replay các log còn lại theo thứ tự số vào một memtable; nếu có entry thì `writeSSTable` với số của log lớn nhất rồi mở nó, rồi xóa các log đó (không có entry thì chỉ xóa log, không tạo SSTable); `lastSeq` = lớn nhất giữa seq replay và `MaxSeq` của mọi SSTable; mở WAL mới với số `maxNum+1`. Không còn `os.Truncate`.

- [ ] **Step 1: Viết test thất bại**:
  - `files_test.go`: `TestScanDir` (log, sst, tmp, file lạ, `maxNum` đúng); `TestWriteSSTableRoundTrip` (memtable có nhiều version và tombstone; `sstable.Open` rồi `Get` khớp; không còn file `.tmp`).
  - `db_test.go`: `TestRecoveryFlushCreatesTable` (ghi vài key, `Close`, `Open`: có `.sst`, log cũ không còn, `Get` đúng); `TestEmptyLogLeavesNoTable` (`Open`/`Close`/`Open` không tạo `.sst`); `TestSequenceContinuesAfterRecoveryFlush` (ghi `k=old`, `Close`, `Open` — lúc này log đã thành SSTable —, `Put k=new`, `Close`, `Open`, `Get k` là `new`; hỏng nếu `lastSeq` chỉ lấy từ WAL); `TestNewerTableShadowsOlder` (`k=1`, reopen, `k=2`, reopen: `Get` là `2`; rồi `Delete k`, reopen: `ErrNotFound` dù SSTable cũ còn `k=1`).
  - Sửa test Phase 1 chỉ chỗ tìm file: `TestTornTailThenWriteSurvives` cắt 3 byte của file `*.log` duy nhất; `TestCrashAtEveryWALOffset` ghi WAL tham chiếu rồi với mỗi `n` tạo thư mục mới (`t.TempDir()`) chứa `000001.log` cắt còn `n` byte. Mọi kiểm tra khác giữ nguyên.
- [ ] **Step 2: Chạy** `go test . -v`. Expected: FAIL (build lỗi hoặc test mới fail).
- [ ] **Step 3: Cài `files.go`** theo Interfaces.
- [ ] **Step 4: Sửa `Open`/`Get`/`Close` trong `db.go`** theo quy tắc `Open`; `Close` đóng WAL và mọi `Reader`.
- [ ] **Step 5: Chạy** `go test -race ./...`. Expected: PASS, gồm cả test Phase 1 đã sửa.
- [ ] **Step 6: Commit** `git add -A && git commit -m "feat: numbered files, recovery flush to SSTable, reads from tables"`.

## Task 4: Xoay WAL và flush nền

**Files:**
- Modify: `db.go`
- Test: `db_test.go`

**Interfaces:**
- Consumes: `writeSSTable`, `scanDir`, `logName`, `tableName`.
- Produces: `Options.MemtableSize int` (0 nghĩa là `4 << 20`); `DB` thêm `imm *memtable.Memtable`, `immLogNum uint64`, `cond *sync.Cond` (trên `db.mu`), `flushDone sync.WaitGroup`, `err error` (lỗi nền, dính). `Get` đọc `mem`, `imm`, rồi `tables`.
- Hành vi:
  - Đầu `write`, nếu `mem.ApproximateSize() >= limit` thì xoay trước khi ghi: chờ `imm == nil` (thoát chờ khi `db.closed` hoặc `db.err != nil`), `wal.Close()`, `imm = mem`, `mem = memtable.New()`, mở WAL số mới, `Broadcast`. Thất bại khi xoay đặt `db.err`.
  - Goroutine flush (khởi động ở `Open`): chờ `imm != nil`; flush `imm` bằng `writeSSTable` **ngoài khóa**; rồi trong khóa: mở `Reader`, đặt lên đầu `tables`, `imm = nil`, xóa file log của `imm`, `Broadcast`. Lỗi thì đặt `db.err`, giữ nguyên `imm` để `Get` vẫn thấy dữ liệu, thoát.
  - `Close`: đặt `closed`, `Broadcast`, chờ goroutine flush xong việc đang dở và thoát, rồi đóng WAL và các `Reader`. Ghi hoặc đọc sau đó trả `ErrClosed`.

- [ ] **Step 1: Viết test thất bại** trong `db_test.go` (dùng `MemtableSize` nhỏ, 1–2KB):
  - `TestFlushCreatesTables`: ghi 300 key; `Close`; có ít nhất một `.sst`; không log nào có `.sst` cùng số; `Open` lại thì mọi `Get` đúng.
  - `TestWritesNotLostAcrossRotation`: 1000 `Put` tuần tự (có overwrite), đọc lại ngay, rồi sau `Close`/`Open`.
  - `TestTombstoneAcrossFlushedTables`: `Put k`, ghi đệm tới khi có SSTable, `Delete k`, ghi đệm tiếp tới khi có SSTable thứ hai: `Get k` là `ErrNotFound`, và vẫn thế sau `Open` lại.
  - `TestLargeValueForcesRotation`: một value lớn hơn `MemtableSize`; không treo, đọc lại đúng.
  - `TestConcurrentReadWriteDuringFlush`: 8 goroutine `Put` rồi `Get` đúng key của mình trên các key không giao nhau, với `MemtableSize` nhỏ để flush liên tục; cuối cùng kiểm toàn bộ; chạy với `-race`.
  - `TestCloseDuringFlush`: ghi nhanh rồi gọi `Close` ngay; `Close` trả về trong thời gian hữu hạn (dùng `select` với `time.After(10s)`), và `Open` lại thấy mọi thao tác đã trả về thành công.
- [ ] **Step 2: Chạy** `go test . -run 'Flush|Rotation|Tombstone|LargeValue|DuringFlush' -v`. Expected: FAIL.
- [ ] **Step 3: Cài xoay WAL và goroutine flush** theo Interfaces; hàm đã có `writeSSTable`, không viết lại.
- [ ] **Step 4: Chạy** `go test -race ./...`. Expected: PASS, không race.
- [ ] **Step 5: Commit** `git add -A && git commit -m "feat: rotate WAL and flush immutable memtable in the background"`.

## Task 5: Kiểm chứng (model, crash khi flush, fuzz)

**Files:**
- Modify: `model_test.go`
- Create: `crash_test.go`, `internal/sstable/fuzz_test.go`

**Interfaces:**
- Consumes: API công khai của DB, `sstable.NewWriter`, `wal.Open`, `scanDir`, `logName`, `tableName`.

- [ ] **Step 1: Sửa `TestModelRandomOps`** để dùng `MemtableSize: 16 << 10` (nhiều lần flush trong 20.000 thao tác); phần còn lại giữ nguyên.
- [ ] **Step 2: Viết `crash_test.go`** (dựng thư mục bằng tay bằng `wal.Open` và `sstable.NewWriter`, rồi `Open`):
  - `TestOpenRemovesLeftoverTmp`: có `000002.sst.tmp` rác cạnh log hợp lệ: `Open` xóa file tạm và dữ liệu trong log vẫn còn.
  - `TestOpenDropsLogAlreadyFlushed`: có cả `000001.log` và `000001.sst` cùng nội dung (crash sau `rename`, trước lúc xóa log): `Open` xóa log, dữ liệu đúng, không nhân đôi, `lastSeq` tiếp tục sau seq lớn nhất.
  - `TestCrashBeforeRename`: có `000001.log` đầy đủ và `000001.sst.tmp` dở dang: dữ liệu đầy đủ sau `Open`.
  - `TestCorruptTableIsReported`: lật một byte trong data block của một SSTable do DB tạo ra: `Get` key nằm trong block đó trả lỗi `errors.Is(err, sstable.ErrCorrupt)`, không trả dữ liệu sai; lật byte trong footer: `Open` trả lỗi bọc `sstable.ErrCorrupt`.
- [ ] **Step 3: Viết fuzz** trong `internal/sstable/fuzz_test.go`: `FuzzParseBlock` (byte bất kỳ vào `parseBlock`, và thân fuzz thứ hai tự thêm CRC đúng rồi gọi `seek` với key bất kỳ; không panic); `FuzzOpen` (ghi byte ra file, `Open`; nếu thành công thì `Get` vài key không panic). Seed: một SSTable hợp lệ nhỏ, bản bị cụt, bản bị lật byte.
- [ ] **Step 4: Chạy** `go test -race ./...`, rồi `go test ./internal/sstable/ -run xxx -fuzz FuzzParseBlock -fuzztime 30s` và `-fuzz FuzzOpen -fuzztime 30s`. Expected: toàn bộ PASS, fuzz không tìm ra crash. Nếu có bug thì thêm test ghim lỗi vào task sở hữu code đó trước khi sửa.
- [ ] **Step 5: Chạy** `go vet ./...` và `gofmt -l .` (không in gì).
- [ ] **Step 6: Commit** `git add -A && git commit -m "test: flush-aware model test, leftover-file recovery and sstable fuzzing"`.

---

## Self-review

- **Spec coverage:** data block ~4KB, index block, footer với magic và chỗ trống cho filter, checksum mỗi block, không nén → Task 1, 2; memtable bất biến, flush nền, xóa WAL cũ, ngưỡng 4MB, `Get` memtable → immutable → SSTable → Task 3, 4; test crash giữa flush, làm hỏng byte, fuzz parser block/SSTable (spec mục 7) → Task 2, 5. Ngoài phase: MANIFEST và LOCK (Phase 3), iterator (Phase 4), compaction và bloom (Phase 5).
- **Quyết định do em đề xuất trong plan** (anh xem lại): số SSTable bằng số của WAL sinh ra nó, nên "log đã flush" nhận ra bằng cùng số; `Open` luôn flush phần WAL còn sót ra SSTable rồi dùng WAL mới, nên bỏ `Truncate` (mỗi lần `Open` có dữ liệu chưa flush sẽ sinh thêm một SSTable nhỏ, Phase 5 compaction sẽ gom); footer có thêm `maxSeq` và CRC riêng (spec chỉ nói magic và offset; thiếu CRC thì một byte `maxSeq` bị lật sẽ làm `lastSeq` sai mà không ai biết); chỉ một immutable memtable tại một thời điểm, writer chờ khi memtable mới đầy mà flush chưa xong; xoay WAL trước khi áp dụng ghi, không phải sau; tìm trong block bằng duyệt tuần tự, chưa có restart point; mọi SSTable giữ mở cả đời DB (Phase 5 sẽ cần bộ nhớ đệm file); mọi thư mục còn `*.tmp` và log mồ côi được dọn bằng cách quét thư mục (Phase 3 thay bằng MANIFEST).
- **Nhất quán kiểu và tên:** `ErrCorrupt`, `blockBuilder`, `parseBlock`, `seek`, `Writer`, `Reader`, `writeSSTable`, `scanDir`, `logName`, `tableName`, `MemtableSize` dùng cùng một tên ở mọi task.
