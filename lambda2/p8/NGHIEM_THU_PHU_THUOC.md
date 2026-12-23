# P8 · Kiểm tra phụ thuộc, tối ưu và dọn dữ liệu ngày 20/12/2026

**Phiên p8d1 trên GO-MO-P0 đạt nghiệm thu rút gọn. V1 giữ quyền công bố.** [Kết quả tổng hợp](../../tests/runtime/lambda2_a18/p8d1/audit.json) · [94 kiểm thử hồi quy](../../tests/runtime/lambda2_a18/p8d1/regression-final.log) · [Biên bản trước](NGHIEM_THU_RUT_GON.md)

## Chốt phạm vi 22 giờ

Không cần chạy 22 giờ. [Lệnh phát lại M02](../../tests/runtime/m07_cutover_20261212/publish.sh) chỉ nạp một giờ, từ 15h đến trước 16h Madrid ngày 12/12/2026. Dựng lại tệp từ các dòng 03h ngày 01/01/2022, đổi nhãn thời gian đúng theo lệnh cũ. Cả 17.672 dòng khớp từng byte với tệp phát lại và bản HDFS, SHA-256 khớp [biên bản gốc](../../tests/runtime/m07_cutover_20261212/summary.json). Hai lượt 15h30 và 15h45 UTC dùng chung dấu sẵn sàng cho giờ 14h UTC. [Lần thứ hai](../../tests/runtime/m07_cutover_20261212/pair.json) dùng lại kết quả của lần đầu.

[Đối chiếu mới](../../tests/runtime/lambda2_a18/p8d1/01-scope.json) khớp số thứ tự, giờ, đường dẫn và trạng thái tệp của 90 tác vụ. Trong lần kiểm tra này 2 lượt thành công và 88 lượt quá hạn, gồm cả 4 lượt từng chờ. Lịch gomo-quarter-hour vẫn báo RUNNING. Các lượt 3–90 tương ứng 22 giờ liên tiếp, từ 15h UTC ngày 12/12 đến hết giờ 12h UTC ngày 13/12. Chúng không có Raw hoặc _READY và nằm ngoài khoảng nạp đã xác nhận của bài thử.

**Quyết định** · Loại 22 giờ khỏi yêu cầu chạy bù của riêng bài thử này. Giữ nguyên lịch, tệp và lịch sử trạng thái. Không coi các giờ đó là đã xử lý thành công. Nếu một bên xuất hiện dữ liệu, trạng thái đổi bất thường hoặc mất đầu vào đã xác nhận, bộ kiểm tra yêu cầu rà soát lại. Không áp dụng ngoại lệ cho nguồn cảm biến hoặc lịch thật.

## Thử đường đọc V2 độc lập

Phần này dùng luồng mô phỏng sim_e2e_20261215 của P5, ba giờ dữ liệu ngày 08/01/2022, độc lập với bài thử M07 tháng 12. Các lệnh chạy trong dịch vụ systemd tạm, giới hạn 85% của một lõi, 1.536 MiB RAM, tối đa 240 giây mỗi bước. Không ghi HDFS, không ghi Kafka, không kích hoạt lại các worker V1 hay chuyển quyền công bố.

| Bước | Kết quả |
|---|---|
| [G08 và M03](../../tests/runtime/lambda2_a18/p8d1/02-clean.json) | Đọc trực tiếp W2 và snapshot V2 gồm 5.258 cảm biến. Kiểm tra hiệu lực tại từng thời điểm. Dựng lại 53.268 khóa của 4.439 cảm biến, khớp ORC Clean. Không chạy Flume hay Sqoop. |
| [M06 và M08](../../tests/runtime/lambda2_a18/p8d1/03-tables.json) | Đối chiếu năm bảng chi tiết, bảng theo giờ và 12 dòng kiểm soát độ phủ từ kết quả Hive V2 đã lưu. Dùng phép kiểm tra số học M08, không nạp đầu ra Pig cũ, không chạy Pig hay tái thực thi Hive. |
| [M07](../../tests/runtime/lambda2_a18/p8d1/04-scan.json) | Quét theo phiên bản và thế hệ. Sổ SQLite riêng ghi ba giờ và một tổng của phạm vi thử, mở lại ghi thêm 0. Bốn manifest và thời điểm marker khớp P5. |
| [Đối chiếu độc lập](../../tests/runtime/lambda2_a18/p8d1/05-independent.json) | Tính lại từ 803.459 bản Raw. Đủ 53.268 khóa, khớp các trường lưu lượng, độ chiếm dụng, tốc độ, độ phủ và dấu vết nguồn. Kiểm tra lại bốn biên nhận sau khi mở sổ bằng tiến trình khác. |
| [Chạy riêng đường tối ưu](../../tests/runtime/lambda2_a18/p8d1/06-v2.json) | Hoàn tất trong 8,27 giây. Chỉ cho phép GET WebHDFS nội bộ ở vùng V2 P2 và P5. Không gọi bộ lập lịch Oozie hoặc tiến trình công cụ cũ. Không ghi thêm kết quả. |

### Hiệu năng theo từng phép đo

| Thay đổi riêng | Trung vị đối chứng | Trung vị tối ưu | Mức giảm |
|---|---:|---:|---:|
| Dùng lại thông tin cảm biến đã chuẩn hóa trong cùng snapshot khi ghép một giờ | 158,40 ms | 108,20 ms | 31,7% |
| Đọc và xác minh bảng độ phủ một lần cho bốn biên nhận M07 | 41,35 ms | 9,94 ms | 76,0% |

Mỗi giờ chạy A–B–A–B–A, tổng cộng 9 đối chứng và 6 lượt tối ưu cho phép ghép. Bước tạo biên nhận chạy 4 đối chứng xen kẽ 3 lượt tối ưu. Dữ liệu, hiệu lực và đầu ra được đối chiếu trong từng lượt. Chênh lệch chỉ áp dụng cho hai bước này. Phiên không đo lại HTTP Dashboard, khả năng chịu tải liên tục hoặc tốc độ toàn pipeline. Không thay cấu hình M13, số worker hoặc tài nguyên dịch vụ.

## Dọn dữ liệu thử

- [Windows](../../tests/runtime/lambda2_a18/p8d1/windows-removed.json) đã bỏ 6 SQLite cũ của hai lượt thử M14 và M16, tổng 55.115.776 byte. Kiểm tra toàn vẹn, hàng đợi trống, 120 Raw đã lưu và các phần dự báo hoàn tất. Kết quả M14 khớp biên bản còn giữ, 53.268 điểm M16 khớp bản đối chứng. [Danh sách và mã băm](../../tests/runtime/lambda2_a18/p8d1/windows-plan.json).
- [GO-MO-P0](../../tests/runtime/lambda2_a18/p8d1/linux-removed.json) đã bỏ 459 tệp tạm của broker riêng đã đóng và các SQLite trùng trong p8s1, thu hồi 145.055.744 byte đã cấp phát. Kiểm tra ID broker, không có tệp đang mở, đối chiếu SQLite với p8s2 và giữ biên bản, sổ, log. [Danh sách](../../tests/runtime/lambda2_a18/p8d1/linux-plan.json).
- Tổng khoảng 190,9 MiB ở hai hệ thống tệp. Dung lượng trống trong WSL không đồng nghĩa tệp VHDX trên ổ D thu nhỏ. Không nén lại VHDX. Giữ dữ liệu gốc, mô hình, tài liệu, bản sao lạnh, p8s2, bằng chứng lỗi và các phiên chưa xác minh. Không xóa tệp chỉ vì ngày tạo cũ.

## An toàn và việc còn lại

GO-MO gốc vẫn tắt tại thời điểm kiểm tra. 248 tệp gốc khớp, kích thước và mốc sửa VHDX gốc giữ nguyên. Trên bản sao, NameNode, DataNode, Kafka và Oozie giữ PID trong lần đối chiếu, không có lần khởi động lại. Hai API 8767 và 18767 chưa bật trong phiên này. M17 và HTTP thuộc [bằng chứng trước](NGHIEM_THU_RUT_GON.md).

Đã tách đường đọc và kiểm tra ba giờ mẫu khỏi bốn công cụ cũ. Còn phải kiểm tra luồng nạp mới và lịch ghi thực tế, thay các điểm gọi cũ trên V1, xác minh khách đọc ngoài dự án, khả năng đọc bù và đường dự phòng. Giữ Flume, Sqoop, Pig và Oozie cho đến khi đủ điều kiện từng khối. Chưa quyết định gỡ dịch vụ, đổi lịch hay chạy thật. Thời gian quan sát sau chuyển thật theo kế hoạch vẫn giữ nguyên.

## Cách kiểm tra lại

Từ gốc dự án, `python -B -m lambda2.p8.review_branch p8d1` chỉ đọc bằng chứng và kiểm tra lại cả p8s2. Chạy `python -B -m unittest -v lambda2.p8.test_branch` để thử các điều kiện từ chối. Dùng Python có dữ liệu múi giờ Europe/Madrid.

Để thử lại với mã mới, kiểm tra GO-MO gốc không đang chạy trên cùng máy. Cần GO-MO-P0 đã sẵn sàng với HDFS và Oozie cho bước kiểm kê lịch. Chỉ bước đầu truy vấn Oozie. Dừng khi một bước lỗi, giữ nguyên biên bản. Các lệnh dưới đây không chạy lại thao tác dọn tệp.

```powershell
$run = 'p8d2'
python -B -m lambda2.p8.review_branch $run --begin
if ($LASTEXITCODE) { throw 'Preflight' }
foreach ($step in 'legacy_scope','standalone','verify_branch','v2_scan') {
    wsl.exe -d GO-MO-P0 -u root -- systemd-run --wait --pipe --collect --quiet --unit="gomo-$run-$step" --working-directory=/mnt/d/ML/BTLBigdata --setenv=WSL_DISTRO_NAME=GO-MO-P0 -p CPUQuota=85% -p MemoryMax=1536M -p MemorySwapMax=0 -p IOWeight=10 -p Nice=15 -p RuntimeMaxSec=240 /bin/bash lambda2/p8/dependency.sh $run $step
    if ($LASTEXITCODE) { throw $step }
}
python -B -m lambda2.p8.review_branch $run --save
```
