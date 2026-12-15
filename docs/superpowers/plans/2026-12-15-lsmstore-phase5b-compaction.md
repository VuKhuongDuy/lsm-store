# LSMStore Phase 5b (Compaction leveled) Implementation Plan

> Người build yêu cầu làm liền, nên plan này ghi các quyết định thiết kế; code và test nằm trong repo.

**Goal:** Compaction nền giữ số file L0 và dung lượng mỗi level trong ngưỡng, bỏ version cũ và tombstone thừa, có back-pressure.

**Spec:** `docs/superpowers/specs/2026-11-23-lsmstore-design.md` (mục 5 Compaction, mục 8 bước 5, mục 10 Phase 5).

## Quyết định thiết kế

1. **Level:** 7 level. L0 xếp mới nhất trước, có thể chồng key. L1 trở lên xếp theo key, không chồng nhau; `Get` tìm nhị phân ra tối đa một file mỗi level.
2. **Trigger:** L0 đủ 4 file, hoặc level n (1 đến 5) vượt `10MB * 10^(n-1)`. File đầu ra khoảng 2MB. Level cuối không compact.
3. **Chọn file:** L0 lấy hết; level khác lấy một file, lần lượt vòng tròn theo key. Cộng mọi file chồng khoảng key ở level dưới.
4. **Version:** chỉ giữ version mới nhất của mỗi key. Iterator đang mở không bị ảnh hưởng vì nó đọc bộ file cũ.
5. **Tombstone:** chỉ bỏ khi không file nào ở level sâu hơn level đầu ra có khoảng key chứa key đó.
6. **File cũ:** ghi MANIFEST (bỏ đầu vào, thêm đầu ra, một record), rồi mới xóa file. Reader được đếm tham chiếu; file đã xóa vẫn đọc được tới khi iterator cuối cùng `Close` (chỉ Unix).
7. **Lỗi:** đọc hoặc ghi lỗi thì bỏ đầu ra, giữ đầu vào, và DB ngừng nhận ghi (giống flush lỗi).
8. **Back-pressure:** L0 đủ 12 file thì writer đợi ở lúc rotate.
9. **Mất MANIFEST:** table chỉ được nhận khi log cùng số còn đó (`Open` đầu tiên bị ngắt giữa chừng). Ngược lại `Open` báo lỗi và không xóa gì. Thư mục kiểu Phase 2 không còn được hỗ trợ.

## File Structure

```
table.go              // a live table and its reference count
levels.go             // which tables form the database, and lookups in them
compaction.go         // picking, merging, installing
compaction_test.go
db.go                 // MODIFY: levels, Get, back-pressure, second goroutine, Open rule
iterator.go           // MODIFY: hold and release table references
internal/sstable      // MODIFY: Smallest, Largest, FileSize, Writer.Size
```

## Tasks

- [x] 1. `Reader.Smallest/Largest/FileSize`, `Writer.Size`.
- [x] 2. Chuyển DB sang level và reference count; mọi test cũ vẫn pass.
- [x] 3. Test compaction (gộp, tombstone, iterator, lỗi đọc, trạng thái crash, `Close`), rồi code.
- [x] 4. Luật mới khi không có MANIFEST.
- [x] 5. Model test với compaction bật, mutation check, cập nhật spec.

## Giới hạn đã biết

- Mỗi iterator mở một iterator con cho từng table, chưa gộp theo level.
- Không có "trivial move": file không chồng ai vẫn được ghi lại.
- Ngưỡng là hằng số; test chỉnh qua trường không export trong `Options`.
