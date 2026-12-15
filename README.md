# LSMStore

Một engine key-value nhúng theo kiến trúc LSM-tree, viết bằng Go, chỉ dùng thư viện chuẩn. Dự án để học: code ngắn, có chú thích, có test, và mọi quyết định thiết kế đều nằm trong [docs/superpowers/specs/2026-11-23-lsmstore-design.md](docs/superpowers/specs/2026-11-23-lsmstore-design.md).

## Dùng thế nào

```go
db, err := lsmstore.Open("data", nil) // nil = cấu hình mặc định
if err != nil { log.Fatal(err) }
defer db.Close()

db.Put([]byte("apple"), []byte("red"))
v, err := db.Get([]byte("apple"))      // lsmstore.ErrNotFound nếu không có
db.Delete([]byte("apple"))

it, _ := db.NewIterator([]byte("a"), []byte("d")) // quét [a, d); nil = không chặn
defer it.Close()
for it.Next() { fmt.Printf("%s=%s\n", it.Key(), it.Value()) }
```

Ví dụ chạy được nằm ở [example_test.go](example_test.go). `DB` an toàn khi dùng từ nhiều goroutine. Mỗi thư mục chỉ mở được một lần (file `LOCK`); mở lần hai trả `ErrLocked`.

`Options` có ba trường: `SyncPolicy`, `SyncInterval`, `MemtableSize`.

- `SyncAlways` (mặc định): `fsync` WAL ở mỗi lần ghi. Ghi nào đã trả về thì không mất kể cả khi mất điện.
- `SyncInterval`: `fsync` định kỳ (mặc định 100ms). Nhanh hơn nhiều, nhưng mất điện có thể mất các ghi trong khoảng đó. Process bị kill thì **không** mất gì, vì dữ liệu đã nằm trong bộ nhớ đệm của hệ điều hành.

## Kiến trúc

```
        Put/Delete                               Get / NewIterator
            │                                          │
            ▼                                          ▼
   ┌──────────────┐  đầy   ┌───────────┐       memtable → immutable →
   │  WAL (.log)  │──────▶ │ memtable  │       L0 (mới → cũ) → L1 … L6
   └──────────────┘        │ (skiplist)│
            ghi vào WAL    └─────┬─────┘
            rồi vào memtable     │ đầy: đóng băng, mở WAL + memtable mới
                                 ▼
                          ┌─────────────┐  flush nền   ┌────────────────────┐
                          │ immutable   │────────────▶ │ L0: các SSTable    │
                          │ memtable    │              │ (có thể chồng nhau)│
                          └─────────────┘              └─────────┬──────────┘
                                                                 │ compaction nền
                                                                 ▼
                                              L1 … L6: SSTable đã sắp xếp,
                                              không chồng nhau trong cùng tầng
```

**Ghi.** Mỗi thao tác được ghi vào WAL trước, rồi vào memtable (skip list). Memtable đầy (mặc định 4MB) thì bị đóng băng; một goroutine nền ghi nó thành SSTable ở L0, rồi xóa WAL tương ứng. Nếu bản đóng băng trước chưa flush xong thì người ghi phải chờ. Khi L0 có từ 12 file trở lên, người ghi cũng chờ (back-pressure).

**Đọc.** `Get` đi từ mới đến cũ và dừng ở nơi đầu tiên thấy key (tombstone cũng là "thấy": trả `ErrNotFound`): memtable, immutable memtable, các file L0 từ mới đến cũ (vì chúng chồng nhau), rồi mỗi tầng L1 trở xuống chỉ cần tìm tối đa một file. **WAL không được đọc khi `Get`**, nó chỉ dùng để khôi phục lúc `Open`. **MANIFEST cũng không được đọc khi `Get`**: nó ghi lại file nào còn sống, và `Open` nạp nó vào RAM một lần.

**Quét.** `NewIterator` trộn (heap) memtable, immutable memtable và mọi SSTable. Nó thấy dữ liệu đúng như lúc được tạo (snapshot theo số thứ tự ghi), chỉ giữ phiên bản mới nhất của mỗi key và bỏ tombstone.

### SSTable

```
data block │ data block │ … │ filter block │ index block │ footer (52 byte)
```

- Data block ~4KB, mỗi block có CRC32C. Đọc lười, khi cần mới đọc.
- **Nén tiền tố:** mỗi entry chỉ lưu phần key khác với key liền trước. Cứ 16 entry lại có một entry lưu nguyên key ("restart"), và offset các restart nằm cuối block. Tìm key là tìm nhị phân trên các restart rồi quét tối đa 16 entry.
- Index (key cuối của mỗi block) nằm trong RAM, nên tìm ra block cần đọc không tốn I/O.
- Filter block là bloom filter (10 bit/key, 7 hàm hash). `Get` hỏi filter trước, nên key chắc chắn không có thì không phải đọc block nào.
- Footer chứa vị trí index, filter, số thứ tự ghi lớn nhất, magic và CRC.

### MANIFEST và khôi phục

MANIFEST là log chỉ-nối-thêm các bản ghi "thêm table ở tầng n", "bỏ table", "log hiện tại", "seq cuối". Một lần nén/xóa file ghi **một** bản ghi duy nhất vừa bỏ file cũ vừa thêm file mới, nên không có trạng thái nửa vời. Thứ tự luôn là: ghi file mới → ghi MANIFEST → mới xóa file cũ. Mỗi lần `Open` ghi lại MANIFEST thành bản chụp gọn.

`Open` đọc MANIFEST, replay các WAL còn sót thành SSTable, và xóa mọi file không được MANIFEST nhắc tới (file dang dở của lần chạy trước). WAL bị cụt hoặc hỏng ở cuối thì được replay đến chỗ hỏng.

### Compaction

- 7 tầng. L0 giữ các bảng mới flush, chồng nhau được. L1 trở xuống sắp theo key, không chồng nhau.
- Khởi động khi L0 có 4 file (lấy hết L0) hoặc khi tầng n (1 đến 5) vượt `10MB × 10^(n-1)`. Tầng ≥ 1 lấy một file, luân phiên theo con trỏ, cộng với các file chồng lên nó ở tầng dưới.
- Chỉ giữ phiên bản mới nhất của mỗi key. Tombstone chỉ bị bỏ khi không tầng nào sâu hơn có file chứa key đó, nếu không bản cũ ở dưới sẽ sống lại.
- Iterator đang mở vẫn đọc file cũ nhờ đếm tham chiếu; file bị `unlink` ngay, còn kernel giữ nội dung cho đến khi iterator cuối cùng đóng.
- Lỗi đọc hoặc ghi khi nén: bỏ file mới, giữ file cũ, `DB` ngừng nhận ghi (dữ liệu cũ vẫn đọc được).

## Số liệu

Đo bằng [cmd/lsmbench](cmd/lsmbench/main.go). Mỗi kịch bản kiểm tra giá trị đọc được, và cả lần chạy dưới đây không có kết quả sai nào.

- Máy: Apple M3 Pro (11 lõi), macOS, Go 1.24, build native (`GOARCH=arm64`).
- Dữ liệu: 1.000.000 key (16 byte) × value 100 byte ≈ 111 MB, `SyncInterval`, các tùy chọn khác mặc định. `fillsync` dùng `SyncAlways` và 2.000 lần ghi.
- Mỗi kịch bản chỉ chạy **một lần**, nên coi sai số là vài chục phần trăm chứ không phải vài phần trăm.

| Kịch bản | ops/s | p50 | p99 | ghi chú |
|---|---:|---:|---:|---|
| `fillseq` (ghi tuần tự) | 321.612 | 1,5µs | 7,0µs | 55 file, 106MB trên đĩa |
| `fillrandom` (ghi ngẫu nhiên) | 252.870 | 1,9µs | 8,3µs | 52 file, 106MB trên đĩa |
| `readrandom` (1 goroutine) | 349.360 | 2,5µs | 7,9µs | mọi key đều có |
| `readrandom` (8 goroutine) | 1.089.740 | 4,0µs | 79,7µs | |
| `readmiss` (1 goroutine) | 1.903.113 | 0,4µs | 2,4µs | key không tồn tại, nằm giữa các key có thật |
| `scan` (toàn bộ) | 6.427.602 | - | - | 711 MB/s dữ liệu người dùng |
| `fillsync` (`SyncAlways`) | 354 | 3,0ms | 4,5ms | mỗi lần ghi chờ một `fsync` |

Cách đọc các số này:

- **Đừng so với số của LevelDB hay RocksDB.** Khác máy, khác cấu hình, và đây là engine để học.
- **Đây không phải số đọc từ đĩa.** 111MB nằm gọn trong bộ nhớ đệm của hệ điều hành, nên `readrandom` đo chi phí của engine (index, bloom filter, giải mã block), không đo độ trễ đĩa.
- **Bloom filter có tác dụng:** hỏi key không tồn tại nhanh hơn hỏi key có thật khoảng 6 lần. Benchmark riêng `BenchmarkGetAbsent` trong `internal/sstable` cho 2.400ns xuống 133ns/lần khi thêm filter.
- **Ghi an toàn chậm hơn vài trăm lần.** `fillsync` chỉ đạt 354 ops/s vì mỗi lần ghi đợi `fsync` (~3ms trên máy này). Đó là giá của việc ghi nào trả về cũng không mất khi cắt điện; `SyncInterval` là cách đổi độ bền lấy tốc độ.
- **Nén tiền tố** làm 111MB dữ liệu chiếm 106MB trên đĩa (trước đó 118MB). Tốc độ đọc không đổi rõ rệt; quét có thể chậm đi chút ít vì phải dựng lại key, nhưng số đo của em dao động quá nhiều để khẳng định.
- p99 của ghi cao hơn p50 khoảng 4 đến 5 lần, và giá trị lớn nhất (khoảng 10ms) là những lần ghi phải chờ flush hoặc compaction.

Chạy lại:

```
go build -o lsmbench ./cmd/lsmbench   # trên máy Apple Silicon, thêm GOARCH=arm64 nếu Go của anh là bản amd64
./lsmbench -n 1000000 -threads 8
```

## Kiểm chứng

- `go test -race ./...`: test đơn vị, test so sánh với một `map` chuẩn (cả `Get` lẫn quét) trên chuỗi thao tác ngẫu nhiên, có cả compaction.
- Crash test: cắt cụt WAL ở mọi vị trí, lật byte trong file, và dựng sẵn trạng thái dở dang giữa flush và giữa compaction.
- [kill_test.go](kill_test.go): tiến trình con ghi liên tục rồi bị `SIGKILL` ở thời điểm ngẫu nhiên, cha mở lại cùng thư mục và kiểm tra mọi ghi đã được xác nhận vẫn còn. Lặp 40 vòng trên một thư mục. Đã thử cố tình làm hỏng thứ tự "ghi MANIFEST rồi mới xóa file" và nó bắt được, nhưng chỉ khi kill rơi đúng khe hẹp, nên chạy nhiều lần thì tin cậy hơn.
- Fuzz cho parser của WAL, MANIFEST, block, file SSTable và bloom filter. Khi chạy `go test -fuzz`, thêm `-fuzzminimizetime 1x`, nếu không bước thu nhỏ mặc định 60 giây làm tốc độ chạy trông như bị đứng.

## Giới hạn đã biết

- **Chỉ chạy trên Unix** (khóa thư mục bằng `flock`, xóa file đang mở).
- **Chưa kiểm chứng mất điện thật.** Test kill chỉ mô phỏng tiến trình chết, không mô phỏng đĩa mất dữ liệu chưa `fsync`.
- Lỗi khi flush hoặc compaction làm `DB` ngừng nhận ghi cho đến khi mở lại.
- Iterator mở một con trỏ cho mỗi SSTable (chưa gộp theo tầng), và iterator giữ lâu sẽ giữ chỗ trên đĩa của các file cũ.
- Key được nén tiền tố nhưng giá trị thì không nén (không có Snappy). Không có "trivial move" khi nén, các ngưỡng là hằng số.
- Thư mục dữ liệu không có MANIFEST thì `Open` báo lỗi, trừ khi chỉ là lần mở đầu tiên bị ngắt giữa chừng. Thư mục tạo từ thời Phase 2 không còn mở được. Các file SSTable viết trước khi có nén tiền tố (magic kết thúc bằng `01`) cũng bị từ chối với lỗi hỏng file, không đọc sai âm thầm; dữ liệu cũ phải ghi lại.
- Compaction nằm ngay ở package gốc ([compaction.go](compaction.go), [levels.go](levels.go), [table.go](table.go)), không phải `internal/compaction` như spec gợi ý ban đầu, vì nó cần truy cập thẳng vào trạng thái của `DB`.

## Bố cục

```
db.go, iterator.go          API công khai, ghi/đọc/flush/Open/Close
compaction.go, levels.go, table.go
internal/wal/               write-ahead log, CRC từng bản ghi
internal/memtable/          skip list
internal/sstable/           writer, reader, block, bloom filter
internal/manifest/          log các thay đổi của tập file
internal/iterator/          trộn nhiều nguồn đã sắp xếp (heap)
internal/ikey/              khóa nội bộ (key, seq, kind)
cmd/lsmbench/               benchmark
docs/superpowers/           spec và các plan từng phase
```
