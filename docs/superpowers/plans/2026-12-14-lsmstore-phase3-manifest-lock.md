# LSMStore Phase 3 (MANIFEST và LOCK) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Chỉ một process mở được một thư mục dữ liệu; danh sách SSTable hợp lệ được ghi bền trong MANIFEST thay vì suy ra từ việc liệt kê thư mục.

**Architecture:** `internal/manifest` là log append-only các `Edit` (thêm/bỏ table, log number, last seq), mỗi record có CRC. Mỗi lần `Open` ghi lại MANIFEST thành một snapshot (ghi file tạm, fsync, `rename`), sau đó mới xóa bất cứ file nào. LOCK dùng `flock`, kernel tự nhả khi process chết.

**Tech Stack:** Go stdlib only (`os`, `syscall`, `hash/crc32`, `encoding/binary`, `os/exec` trong test).

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 3, mục 5 MANIFEST, mục 7, mục 10 Phase 3). Phase 2: `docs/superpowers/plans/2026-11-24-lsmstore-phase2-sstable-flush.md`.

## Global Constraints

- Chỉ stdlib. Go >= 1.22. Module `lsmstore`. Comment, tên test, thông báo lỗi trong code viết bằng tiếng Anh.
- MANIFEST là log append-only; **fsync MANIFEST xong mới được xóa file cũ**.
- Một process mở một thư mục dữ liệu tại một thời điểm (file `LOCK`).
- Chỉ hỗ trợ Unix (macOS, Linux) vì `syscall.Flock`.
- `go test -race ./...` luôn phải sạch.
- Ngoài phạm vi: compaction, bloom filter, iterator. Mọi table vẫn ở level 0; `Get` vẫn duyệt theo số file giảm dần.

## Thay đổi so với Phase 2 (ghi lại, không đổi âm thầm)

- Quy tắc "log có SSTable cùng số thì đã flush" đổi thành "log có số `< LogNum` trong MANIFEST thì đã flush". Quy tắc cũ sai khi compaction (Phase 5) xóa table gốc.
- File `.sst` không có trong MANIFEST là file thừa và bị xóa khi `Open`.
- Thư mục của Phase 2 (chưa có MANIFEST): nhận mọi `.sst` vào level 0 và áp dụng quy tắc cũ cho log. Không xóa table nào. **Phase 5 phải xem lại điểm này**, vì khi đã có compaction, mất MANIFEST rồi nhận hết file sẽ làm sống lại key đã xóa.

## Review Focus

1. MANIFEST hỏng (lật bit giữa file, length khổng lồ, file rỗng): `Open` trả `manifest.ErrCorrupt` và **không xóa file nào**. Nếu âm thầm bỏ qua phần sau, các table bị coi là thừa và bị xóa. (Task 2, 3)
2. Crash sau khi `rename` table nhưng trước khi ghi MANIFEST: table thừa bị bỏ, dữ liệu lấy lại từ log, không mất, không nhân đôi. (Task 3)
3. MANIFEST liệt kê một table không còn trên đĩa: `Open` báo lỗi, không xóa gì, không chạy tiếp với dữ liệu thiếu. (Task 3)
4. Process thứ hai mở cùng thư mục: nhận `ErrLocked` và không đụng vào file nào. `Open` thất bại phải nhả khóa. (Task 1)
5. Số của WAL mới không bao giờ nhỏ hơn `LogNum`, nếu không các ghi đã thành công bị coi là đã flush và mất ở lần `Open` sau. (Task 3)

## File Structure

```
lock_unix.go                       // lock the data directory
lock_test.go
internal/manifest/manifest.go      // Edit, State, encoding, Load, Writer
internal/manifest/manifest_test.go
internal/manifest/fuzz_test.go
db.go                              // MODIFY: lock, Open flow, flush writes the manifest
manifest_db_test.go                // recovery scenarios with a manifest
files_test.go                      // MODIFY: listFiles skips LOCK and MANIFEST
```

---

### Task 1: File LOCK

**Files:** Create `lock_unix.go` (`//go:build unix`), `lock_test.go`; Modify `db.go`, `files_test.go`.

**Interfaces:**
- Produces: `var ErrLocked = errors.New("lsmstore: directory is in use")`; `func lockDir(dir string) (*os.File, error)` — mở/tạo `dir/LOCK`, `syscall.Flock(fd, LOCK_EX|LOCK_NB)`, `EWOULDBLOCK` thành `ErrLocked`. Đóng file là nhả khóa. Không bao giờ xóa file `LOCK`.
- `Open` lấy khóa ngay sau `MkdirAll`, trước mọi thao tác khác; mọi đường lỗi đều nhả khóa. `Close` nhả khóa sau cùng.

- [ ] **Step 1: Viết test thất bại** (`lock_test.go`):
  - `TestSecondOpenIsRejected`: `Open` lần hai khi chưa `Close` trả `errors.Is(err, ErrLocked)`; danh sách file và nội dung thư mục không đổi; DB đầu vẫn `Put`/`Get` được.
  - `TestCloseReleasesLock`: `Close` rồi `Open` thành công.
  - `TestFailedOpenReleasesLock`: thư mục có `000001.sst` rác → `Open` lỗi; xóa file đó → `Open` thành công.
  - `TestLockAcrossProcesses`: chạy lại chính test binary (`os.Args[0]`, biến môi trường `LSM_LOCK_DIR`) làm process con: con `Open`, in `ready`, chờ. Cha nhận `ErrLocked`; kill con; cha `Open` thành công.
  - Sửa `listFiles` để bỏ qua `LOCK` và `MANIFEST`.
- [ ] **Step 2:** `go test . -run Lock` → FAIL (`undefined: ErrLocked`).
- [ ] **Step 3:** Cài `lockDir` và nối vào `Open`/`Close`.
- [ ] **Step 4:** `go test -race ./...` → PASS.
- [ ] **Step 5:** `git add -A && git commit -m "feat: lock the data directory"`

### Task 2: Package manifest

**Files:** Create `internal/manifest/manifest.go`, `manifest_test.go`, `fuzz_test.go`.

**Interfaces:**
```go
const FileName = "MANIFEST"
var ErrCorrupt = errors.New("manifest: corrupt file")

type Table struct{ Num uint64; Level uint8 }
type Edit struct{ Add []Table; Remove []uint64; LogNum, LastSeq uint64 } // zero = unchanged
type State struct{ Tables []Table; LogNum, LastSeq uint64 }              // Tables ascending by Num

func (s *State) Apply(e Edit) error            // adding a present or removing an absent table: ErrCorrupt
func Load(dir string) (st State, exists bool, err error)
func Create(dir string, st State) (*Writer, error) // snapshot to MANIFEST.tmp, fsync, rename, fsync dir
func (w *Writer) Append(e Edit) error          // synced before it returns; errors are sticky
func (w *Writer) Close() error
```

Record: `length(4) | crc32c(length)(4) | crc32c(payload)(4) | payload`, little-endian. Payload là chuỗi field `tag uvarint | giá trị`: 1 = add (num, level), 2 = remove (num), 3 = logNum, 4 = lastSeq. Tag lạ là `ErrCorrupt`.

`Load` chỉ tha cho **record cuối bị ghi dở** (mỗi record được fsync riêng nên chỉ record cuối có thể dở):

| Gặp | Xử lý |
|---|---|
| còn ít hơn 12 byte, hoặc phần còn lại toàn byte 0 | dừng, coi là đuôi dở |
| CRC của length sai | `ErrCorrupt` |
| length đúng CRC nhưng lớn hơn phần còn lại | dừng, coi là đuôi dở |
| CRC payload sai, record kết thúc đúng cuối file | dừng, coi là đuôi dở |
| CRC payload sai, phía sau còn dữ liệu | `ErrCorrupt` |
| file không có record hoàn chỉnh nào | `ErrCorrupt` |

- [ ] **Step 1: Viết test thất bại:**
  - `TestCreateLoadRoundTrip`, `TestLoadMissing` (`exists == false`, không lỗi).
  - `TestAppendAppliesEdits`: thêm 2, 4; `Edit{Remove: {2,4}, Add: {{7,1}}}` → chỉ còn `{7,1}`; `LogNum`, `LastSeq` không giảm.
  - `TestApplyRejectsImpossibleEdit`.
  - `TestTruncatedAtEveryOffset`: cắt MANIFEST 3 record ở mọi độ dài: trong record đầu → `ErrCorrupt`; sau đó → đúng state của các record còn nguyên.
  - `TestFlippedByte`: lật từng byte: record không phải cuối → `ErrCorrupt`; record cuối → `ErrCorrupt` hoặc state trước record đó. Không bao giờ ra state khác.
  - `TestCreateReplacesAtomically`: có `MANIFEST.tmp` rác và `MANIFEST` cũ → `Create` ghi đè đúng, không còn `.tmp`.
  - `FuzzLoad`: byte bất kỳ (kèm nhánh tự tính lại hai CRC của record đầu): không panic, lỗi chỉ là `ErrCorrupt`.
- [ ] **Step 2:** `go test ./internal/manifest/` → FAIL.
- [ ] **Step 3:** Cài `manifest.go`.
- [ ] **Step 4:** `go test -race ./internal/manifest/` và `-fuzz FuzzLoad -fuzztime 30s` → PASS.
- [ ] **Step 5:** `git add -A && git commit -m "feat(manifest): append-only table list with checksummed records"`

### Task 3: DB dùng MANIFEST (Open và flush)

`Open` và flush phải đổi **trong cùng một task**: nếu `Open` xóa table thừa mà flush chưa ghi MANIFEST thì table mới bị xóa.

**Files:** Modify `db.go`; Create `manifest_db_test.go`.

**Interfaces:**
- Consumes: `manifest.Load/Create/Append`, `writeSSTable`, `scanDir`, `lockDir`.
- Produces: `DB` thêm `manifest *manifest.Writer`, `lock *os.File`.

Thứ tự trong `Open`:
1. Khóa thư mục. `manifest.Load`, `scanDir`.
2. Xác định table sống và log đã flush (theo MANIFEST, hoặc theo quy tắc Phase 2 nếu chưa có MANIFEST).
3. Mở **mọi** table sống. Lỗi thì dừng, chưa xóa gì.
4. Replay các log còn lại; nếu có entry thì `writeSSTable` với số log lớn nhất, mở `Reader` cho nó.
5. `newLogNum = max(maxNum+1, state.LogNum)`; `lastSeq` = lớn nhất của WAL, table, MANIFEST.
6. `manifest.Create` với snapshot mới.
7. **Chỉ bây giờ mới xóa:** file `.tmp`, log đã flush, log vừa replay, `.sst` không có trong danh sách.
8. Mở WAL `newLogNum`.

Flush nền: `writeSSTable` → mở `Reader` → `manifest.Append(Edit{Add: {num, 0}, LogNum: logNum của WAL đang dùng, LastSeq: r.MaxSeq()})` → đổi `imm`/`tables` → xóa log. `Append` lỗi thì đặt `db.err`, giữ `imm` và log.

- [ ] **Step 1: Viết test thất bại** (`manifest_db_test.go`, dựng thư mục bằng tay khi cần):
  - `TestFlushIsRecordedInManifest`: ghi đến khi có vài table, `Close`: `Load` liệt kê đúng các `.sst` trên đĩa.
  - `TestOrphanTableIsRemoved`: đã có MANIFEST, thêm một `.sst` ngoài danh sách: nó bị xóa và dữ liệu của nó không đọc được.
  - `TestCrashBeforeManifestAppend`: MANIFEST có `LogNum: 1` và không table nào, kèm `000001.log` và `000001.sst`: dữ liệu lấy từ log, đọc đúng. (Phải có MANIFEST, nếu không quy tắc Phase 2 sẽ bỏ log.)
  - `TestStaleLogIsNotReplayed`: log có số `< LogNum` bị xóa, giá trị của nó không xuất hiện.
  - `TestMissingTableFailsOpen`, `TestCorruptManifestDeletesNothing`: `Open` lỗi, danh sách file không đổi.
  - `TestNewLogNumberNotBelowLogNum`: MANIFEST có `LogNum: 50`, thư mục trống: `Put`, `Close`, `Open`, `Get` thấy giá trị.
  - `TestOpenAdoptsPhase2Directory`: table và log dựng bằng tay, không MANIFEST: mọi dữ liệu còn, sau đó có MANIFEST.
  - `TestManifestAppendFailureKeepsData`: đóng `db.manifest` từ test rồi ghi đến khi `Put` lỗi; dữ liệu đã ghi vẫn đọc được và còn sau `Open` lại.
- [ ] **Step 2:** `go test . -run 'Manifest|Orphan|Stale|Missing|LogNum|Adopts'` → FAIL.
- [ ] **Step 3:** Sửa `Open`, `flushLoop`, `Close` theo trên.
- [ ] **Step 4:** `go test -race ./...` → PASS, gồm test Phase 1 và 2.
- [ ] **Step 5:** `git add -A && git commit -m "feat: track live tables in the manifest"`

### Task 4: Kiểm chứng

**Files:** Modify `manifest_db_test.go`, `model_test.go`.

- [ ] **Step 1:** `TestCrashAtEveryRecoveryStep`: thư mục mẫu có MANIFEST, table, hai log. Với mỗi trạng thái trung gian của `Open` (sau bước 4, sau bước 6, sau mỗi lần xóa ở bước 7), dựng lại trạng thái đó, `Open`, so với model. Model test thêm kiểm tra: sau mỗi lần mở lại, tập `.sst` trên đĩa bằng đúng tập trong MANIFEST.
- [ ] **Step 2:** `go test -race -count=5 ./...`, `go vet ./...`, `gofmt -l .` → sạch.
- [ ] **Step 3:** Ghi một mục "Phase 3 đã chốt" vào spec; `git add -A && git commit -m "test: crash recovery with a manifest"`
