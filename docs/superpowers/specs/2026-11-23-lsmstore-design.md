# LSMStore — Thiết kế

Ngày: 2026-11-23 · Trạng thái: **chờ duyệt**

## 1. Mục đích (intent)

Xây một storage engine kiểu LSM-tree bằng Go, dạng thư viện nhúng (embedded), chỉ dùng stdlib.

Lý do:
- Luyện Go ở mức sâu (concurrency, file I/O, thiết kế định dạng file) và thể hiện năng lực qua một dự án có thật.
- Hiểu cách database tổ chức dữ liệu trên file, để sau này tự dựng được thành phần tùy biến cho bài toán đặc thù mà Redis/Postgres cho quá nhiều tính năng.
- Có thứ dùng được: engine nhỏ, gọn, đọc hiểu và sửa được.

## 2. Mục tiêu / Không phải mục tiêu / Điều khiến dự án thất bại

**Mục tiêu**
- API KV nhúng: `Open`, `Put`, `Get`, `Delete`, `Iterator` (range scan), `Close`. Key và value là `[]byte`.
- Bền vững: không mất dữ liệu đã được xác nhận theo sync policy; recover đúng sau crash.
- Code đọc được như tài liệu học, có test, benchmark, README giải thích kiến trúc.

**Không phải mục tiêu (v1)**
- Server mạng (ví dụ giao thức Redis): giai đoạn sau.
- Transaction nhiều key, MVCC đầy đủ, nén dữ liệu, mã hóa, replication.
- Đua hiệu năng với RocksDB hay Pebble.

**Anti-goal (kết quả "chạy được nhưng vẫn là thất bại")**
- Engine chạy nhưng không ai chứng minh được nó đúng: thiếu test crash và test so với mô hình chuẩn.
- Một khối code lớn không tách lớp, không đọc hiểu được.
- Dự án bỏ dở giữa chừng vì quá tham. Vì vậy chia mốc, mỗi mốc phải chạy được.

## 3. Ràng buộc

- Chỉ dùng stdlib. Công cụ test của Go (`testing`, fuzz, `-race`) được dùng.
- Một process mở một thư mục dữ liệu tại một thời điểm (khóa bằng file LOCK).
- Go >= 1.22.
- Tên module: `lsmstore` (đổi sang đường dẫn GitHub khi publish).

## 4. Các hướng đã cân nhắc

| Hướng | Đánh đổi |
|---|---|
| Bitcask (append-only log + hash index trong RAM) | Đơn giản nhưng key phải vừa RAM, không có range scan. Ít chiều sâu. |
| **LSM-tree (đã chọn)** | Ghi nhanh, có range scan, dữ liệu lớn hơn RAM được. Khó ở compaction và recovery. |
| B+Tree | Đọc tốt, dẫn tới SQL, nhưng khó nhất (page, split, buffer pool). |

Trong LSM, compaction có hai kiểu:
- **Leveled (đã chọn):** đọc nhanh, ít dung lượng thừa, ghi bị khuếch đại nhiều. LevelDB và RocksDB dùng mặc định.
- Size-tiered: ghi nhẹ, đọc chậm hơn, tốn dung lượng. Cassandra dùng mặc định.

Lý do chọn leveled: cần range scan và đọc có chặn trên, và tài liệu LevelDB đầy đủ để đối chiếu.

## 5. Kiến trúc

```
Put ──► WAL (append, fsync theo policy) ──► Memtable (skip list)
                                              │ đầy (~4MB)
                                              ▼
                                    Immutable memtable ──flush (goroutine nền)──► SSTable ở L0
                                                                                      │
                                                          compaction (goroutine nền)  ▼
                                                                        L1 ─► L2 ─► ... ─► L6
Get: memtable → immutable memtable → L0 (mới nhất trước) → L1..L6 (mỗi level tối đa 1 file)
```

### Thành phần

**Key nội bộ.** `userKey + sequence number (uint64) + kind (Put|Delete)`. Sắp xếp theo userKey tăng dần rồi sequence giảm dần. Xóa ghi tombstone.

**WAL.** Mỗi record: CRC32, độ dài, payload. Khi replay, gặp record hỏng hoặc cụt ở cuối thì dừng và cắt bỏ phần đó (đây là trường hợp crash giữa lúc ghi). Sync policy cấu hình được: `SyncAlways` hoặc `SyncInterval`.

**Memtable.** Skip list. Một writer, nhiều reader đồng thời. Khi đạt ngưỡng kích thước thì chuyển thành immutable và tạo memtable + WAL mới; goroutine nền flush immutable ra SSTable rồi xóa WAL cũ.

**SSTable (bất biến).** Gồm: các data block (~4KB, entry sắp xếp), index block (key cuối mỗi block → offset), bloom filter (10 bit/key), footer có magic number và offset của index/filter. Mỗi block có checksum. Key được nén tiền tố (xem phần "Đã chốt khi làm nén tiền tố"); giá trị chưa nén.

**MANIFEST.** Log append-only ghi các sự kiện thêm/xóa file SSTable theo level và sequence number lớn nhất. Khi `Open`, replay MANIFEST để biết trạng thái hiện tại. Cập nhật MANIFEST phải xong (fsync) trước khi file cũ bị xóa.

**Compaction (leveled, đơn giản hóa).**
- 7 level L0..L6. L0 có thể chồng key, L1 trở lên không chồng.
- Trigger L0: 4 file. Dung lượng tối đa: L1 = 10MB, mỗi level sau nhân 10.
- Chọn file ở Ln cộng các file chồng key ở Ln+1, merge vào file mới (~2MB mỗi file) ở Ln+1. Bỏ tombstone khi không còn level thấp hơn chứa key đó, và bỏ phiên bản cũ không còn snapshot nào cần.
- Một goroutine compaction nền. Có back-pressure: nếu L0 quá nhiều file thì làm chậm hoặc chặn writer.

**Iterator.** Merging iterator (heap) trên memtable, immutable memtable và các SSTable; bỏ phiên bản cũ và tombstone. Giữ snapshot theo sequence number trong suốt vòng đời iterator.

**Concurrency.** Một mutex bảo vệ "version" (danh sách file hiện tại). Reader lấy tham chiếu version bất biến, không bị compaction làm hỏng giữa chừng; file chỉ bị xóa khi hết reader dùng.

## 6. Cấu trúc package (gợi ý)

```
lsmstore/
  db.go            // API công khai
  internal/wal/
  internal/memtable/   // skip list
  internal/sstable/    // writer, reader, block, bloom
  internal/manifest/
  internal/compaction/
  internal/iterator/   // merging iterator
  cmd/lsmbench/        // benchmark
```

## 7. Kiểm chứng

- **Model-based test:** chạy chuỗi thao tác ngẫu nhiên song song trên `map` chuẩn và LSMStore, so kết quả (Get và scan).
- **Fuzz** cho parser của WAL, block, SSTable.
- **Crash test:** cắt cụt WAL ở mọi offset, làm hỏng byte trong file, giả lập crash giữa flush và giữa compaction; sau đó `Open` phải recover đúng hoặc báo lỗi rõ ràng, không trả dữ liệu sai.
- `go test -race ./...` luôn phải sạch.
- Benchmark: ghi tuần tự/ngẫu nhiên, đọc, scan, có số liệu trong README.

## 8. Thứ tự thực hiện (mỗi mốc chạy được)

1. WAL + memtable (put/get/delete, recover từ WAL).
   - *Chạy được:* `Put/Get/Delete` trong RAM, mọi ghi đều đi qua WAL; `Open` lại thì recover từ WAL, kể cả khi cuối log bị cụt hoặc hỏng.
2. Flush ra SSTable, đọc lại bằng `Get`.
   - *Chạy được:* memtable đầy (~4MB) thì ghi ra file SSTable (data block ~4KB, index block, footer, checksum mỗi block), và `Get` đọc lại được từ file.
3. MANIFEST, quản lý nhiều file, recovery đầy đủ.
   - *Chạy được:* quản lý nhiều SSTable theo level; `Open` replay MANIFEST để khôi phục đúng trạng thái; file LOCK chặn hai process mở cùng một thư mục.
4. Merging iterator và range scan.
   - *Chạy được:* `Iterator` công khai quét theo khoảng key trên memtable và mọi SSTable, bỏ phiên bản cũ và tombstone, giữ snapshot ổn định suốt vòng đời iterator.
5. Compaction leveled và bloom filter.
   - *Chạy được:* compaction nền giữ số file L0 và dung lượng mỗi level trong ngưỡng, có back-pressure; bloom filter giúp `Get` bỏ qua SSTable không chứa key.
6. Benchmark, README, dọn API.
   - *Chạy được:* `cmd/lsmbench` chạy được các kịch bản ghi, đọc, scan; README giải thích kiến trúc kèm số liệu thật.

## 9. Do người build quyết định

Các tham số cụ thể (kích thước block, memtable, số bit bloom), layout byte chính xác của record và block, thuật toán chọn file để compact, và chi tiết back-pressure. Giá trị ở trên là mặc định đề xuất, để cấu hình qua `Options`.

## 10. Các quyết định do em (Claude) đề xuất, chia theo phase

Các quyết định này do Claude đề xuất, anh đã duyệt tổng thể thiết kế nhưng chưa xác nhận từng cái. Mỗi phase chỉ chốt những quyết định của riêng nó; phase sau không được âm thầm đổi quyết định của phase trước mà không ghi lại.

**Áp dụng cho mọi phase**
- Chỉ stdlib, thư viện nhúng trước, server để sau.
- Ngoài phạm vi v1: nén, transaction nhiều key, MVCC đầy đủ, replication.
- Thư mục dự án (repo root): `~/Documents/Project/Playground/golang-database/`. Tên module tạm là `lsmstore`, đổi khi publish.

**Phase 1 — WAL + memtable**
- Memtable là skip list; một writer, nhiều reader.
- WAL record: CRC32 + độ dài + payload; replay dừng và cắt ở record hỏng cuối file.
- Sync policy: `SyncAlways` hoặc `SyncInterval`, cấu hình qua `Options`.
- Ngưỡng memtable mặc định khoảng 4MB.

**Phase 2 — Flush ra SSTable**
- Data block khoảng 4KB, index block, footer có magic number, checksum mỗi block.
- Footer đã có trường offset cho filter block, nhưng để trống cho tới phase 5.
- Chưa nén.

**Phase 3 — MANIFEST và recovery**
- MANIFEST là log append-only; fsync MANIFEST xong mới được xóa file cũ.
- Khóa thư mục bằng file LOCK.

*Đã chốt khi làm Phase 3:*
- Record MANIFEST: `length | crc(length) | crc(payload) | payload`. Chỉ tha record cuối bị ghi dở; hỏng chỗ khác thì `Open` báo lỗi và không xóa gì.
- Mỗi lần `Open` ghi lại MANIFEST thành một snapshot (file tạm, fsync, rename).
- Log có số nhỏ hơn `LogNum` là đã flush. File `.sst` không có trong MANIFEST bị xóa khi `Open`.
- Thư mục chưa có MANIFEST: nhận mọi `.sst` vào level 0. *(Phase 5 đã đổi: chỉ nhận table còn log cùng số, xem bên dưới.)*
- LOCK dùng `flock`, chỉ hỗ trợ Unix.

**Phase 4 — Merging iterator và range scan**
- Merging iterator bằng heap; snapshot theo sequence number, giữ trong suốt vòng đời iterator.

*Đã chốt khi làm Phase 4:*
- `NewIterator(start, end)` quét `[start, end)`, `nil` là không chặn. `Key`/`Value` là bản copy.
- Mỗi lần `Next` giữ read lock của DB, giữa hai lần thì không giữ khóa nào.
- Đọc một nguồn bị lỗi thì dừng cả lần quét và báo lỗi, không bỏ qua nguồn đó.
- **Phase 5 phải xem lại:** compaction không được bỏ version mà một snapshot đang mở còn thấy, và không được đóng hay xóa table mà iterator đang đọc.

**Phase 5 — Compaction và bloom filter**
- Tham số mặc định kiểu LevelDB: 7 level, trigger L0 = 4 file, L1 = 10MB, mỗi level nhân 10, file đích khoảng 2MB.
- Một goroutine compaction nền, có back-pressure khi L0 quá nhiều file.
- Bloom filter 10 bit/key, ghi vào filter block đã chừa chỗ ở phase 2.

*Đã chốt khi làm compaction:*
- L0 compact khi đủ 4 file và lấy cả 4; level khác lấy một file mỗi lần, vòng tròn theo key. Đủ 12 file ở L0 thì writer đợi.
- Chỉ giữ version mới nhất của mỗi key. Iterator đang mở đọc bộ file cũ, được giữ mở bằng đếm tham chiếu; file được xóa ngay (dựa vào Unix).
- Tombstone chỉ bỏ khi không level sâu hơn nào có khoảng key chứa nó.
- Ghi MANIFEST lỗi thì giữ cả file cũ lẫn file mới; lần `Open` sau dọn file thừa.
- Đọc lỗi khi compact: giữ đầu vào, DB ngừng nhận ghi.
- Mất MANIFEST thì `Open` báo lỗi. Table chỉ được nhận khi log cùng số còn đó (`Open` đầu tiên bị ngắt). **Thư mục kiểu Phase 2 không còn mở được.**

*Đã chốt khi làm bloom filter:*
- Hash FNV-1a 64 bit, trộn bằng finalizer của MurmurHash3, double hashing, 7 lần thử, `max(64, 10*n)` bit. Hash và cách xếp bit là định dạng trên đĩa, không được đổi.
- Filter block nằm trước index block. Table không có filter vẫn đọc được.
- Filter hỏng thì `Open` báo lỗi, không âm thầm bỏ qua.

**Phase 6 — Benchmark và README**
- Benchmark nằm ở `cmd/lsmbench`; README giải thích kiến trúc và có số liệu thật.

*Đã chốt khi làm Phase 6:*
- Kịch bản: `fillseq`, `fillrandom`, `readrandom`, `readmiss`, `scan`, `fillsync`. Mỗi kịch bản kiểm tra giá trị đọc được và thoát với mã 1 nếu có kết quả sai.
- `readmiss` dùng key `<key>m`, nằm giữa các key thật, để chỉ bloom filter mới tránh được việc đọc table.
- Thư viện không có hàm chờ compaction xong, nên benchmark đợi cho đến khi danh sách file trong thư mục đứng yên 1 giây. API công khai không đổi vì benchmark.
- Dọn API: bỏ ghi chú nội bộ khỏi godoc của `DB`, thêm `Example` chạy được. Phần công khai vẫn chỉ gồm `Open`, `DB`, `Iterator`, `Options`, `SyncPolicy` và bốn lỗi.

**Phase 7 — Nén tiền tố trong block**
- Mỗi entry chỉ lưu phần key khác với key liền trước.

*Đã chốt khi làm nén tiền tố:*
- Entry: `kind | seq | shared | unshared | key sau phần chung | độ dài value | value`. Cứ 16 entry (`restartInterval`) có một entry "restart" lưu nguyên key (`shared = 0`).
- Cuối block là danh sách offset của các restart (uint32 mỗi cái), số restart (uint32), rồi CRC. Tìm key: tìm nhị phân trên các restart, rồi quét tuyến tính từ restart đó. Danh sách restart cũng không được tin: phải bắt đầu ở 0, tăng ngặt, nằm trong phần entry, và rỗng khi và chỉ khi block không có entry.
- Filter block không phải danh sách entry nên vẫn chỉ có CRC.
- Magic đổi từ `...0001` sang `...0002`. Table version 1 bị từ chối bằng `ErrCorrupt`, **không đọc được nữa**, vì block cũ có CRC đúng nên nếu giải mã bằng bộ mới sẽ ra dữ liệu sai một cách âm thầm. Dữ liệu cũ phải ghi lại.
- Key mà iterator trả về vẫn hợp lệ sau `Next` (người gọi như merge iterator và compaction giữ key mà không copy). Key phải dựng lại từ phần chung nên được ghi vào một vùng nhớ mới cho mỗi block và không bao giờ bị ghi đè.
- Không nén Snappy, vì giá trị của benchmark là byte ngẫu nhiên, không nén được.
