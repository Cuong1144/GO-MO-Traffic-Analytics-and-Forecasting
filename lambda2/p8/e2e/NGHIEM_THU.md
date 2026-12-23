# Lambda 2.0 từ dữ liệu mới đến Dashboard

Đây là mốc e2e1. [Phiên e2e2](NGHIEM_THU_TU_DONG.md) bổ sung M03 trực tiếp, lịch tự động M07 và M17 theo dõi cả tám nhóm trong lúc xử lý.

**20/12/2026 · GO-MO-P0 · e2e1 · Đạt 12/12 bước rút gọn · Giữ nguyên tuyến V1**

[Biên bản tổng](../../../tests/runtime/lambda2_a18/e2e1/audit.json) · [Ảnh Chrome](../../../tests/runtime/lambda2_a18/e2e1/web-50be49c4/dashboard.png) · [JSON trả về qua HTTP](../../../tests/runtime/lambda2_a18/e2e1/web-50be49c4/status.json) · [107 kiểm thử](../../../tests/runtime/lambda2_a18/e2e1/regression.log)

M13 tạo mới luồng `sim_e2e1_18768066` cho 4.439 cảm biến theo trục mô hình. Ba giờ dữ liệu từ 10 giờ đến hết 12 giờ ngày 10/01/2022 theo giờ Madrid được phát nhanh. Từ khi lấy mốc đầu đến khi kiểm lại HDFS mất khoảng 15 phút đồng hồ. Không chạy bù 22 giờ ngoài phạm vi của [bài lịch sử](../NGHIEM_THU_PHU_THUOC.md).

## Từng điểm kiểm tra

| Bước và bằng chứng | Kết quả |
|---|---|
| [01 · M13](../../../tests/runtime/lambda2_a18/e2e1/01-m13.json) | Kafka riêng xác nhận 799.020 sự kiện, 40,19 giây gồm khởi tạo broker. |
| [02 · Kafka](../../../tests/runtime/lambda2_a18/e2e1/02-raw.json) | Đọc từ offset 0, ba vị trí tiếp theo là 272.700, 272.700 và 253.620. |
| [03 · G01](../../../tests/runtime/lambda2_a18/e2e1/03-g01.json) | Lưu đủ 180 phút lên HDFS. Mỗi phút đủ 4.439 ID phân biệt. |
| [04 · G02–G04](../../../tests/runtime/lambda2_a18/e2e1/04-speed.json) | Làm sạch nhật ký G01, đóng gói rồi đọc lại W1, thử gửi trùng phút cuối. Đủ 180 W1 và 12 khung W2 với 53.268 khóa. P95 riêng phần cập nhật W1 là 1,85 giây. |
| [05 · G05, G06, G08](../../../tests/runtime/lambda2_a18/e2e1/05-sinks.json) | G05 và G08 đọc W2 riêng và so từng thông điệp. Mô hình chạy một lượt sau 11 khung tích lũy, mất 856,8 ms. G06 và G07 nhận cùng 28 phần, ráp khớp 53.268 điểm. |
| [06 · G07](../../../tests/runtime/lambda2_a18/e2e1/06-g07.json) | Đọc lại ORC/Snappy khớp bảng dự báo. Hive trả 53.268 dòng cùng mã. Xác minh `_FORECAST_READY` và manifest. |
| [07 · G08 và Clean](../../../tests/runtime/lambda2_a18/e2e1/07-clean.json) | 17.756 khóa mỗi giờ. Đọc lại ORC có phiên bản danh mục và thông tin nguồn W2. |
| [08 · Hive/Tez, M06–M08](../../../tests/runtime/lambda2_a18/e2e1/08-batch.json) | Kiểm tra bảy đầu ra và bốn dấu hoàn tất gồm ba giờ và tổng của ba giờ. Quét lặp không sinh việc trùng. Đối chiếu từng giờ đều đủ 60/60 phút, chênh lệch 0 lượt xe. |
| [09 · MySQL](../../../tests/runtime/lambda2_a18/e2e1/09-sql.json) | So từng dòng của 14 bảng với SQLite trước khi công bố thế hệ 1 trên máy chủ tạm. Hai bảng không có dữ liệu là cấu hình nguồn và hiệu chỉnh muộn. |
| [10 · API V2](../../../tests/runtime/lambda2_a18/e2e1/10-api.json) | 30 yêu cầu sau khởi động, ba luồng gọi luân phiên hai cảm biến, P95 26,52 ms. ID cảm biến sai trả 400. Mã dự báo không tồn tại không trả lượt khác. Đây là mẫu nhỏ có bộ nhớ đệm, chưa đo tải sản xuất. |
| [11 · Chrome](../../../tests/runtime/lambda2_a18/e2e1/web-50be49c4/browser.json) | Mở đúng HTML M11, đổi 1001 → 1002 → 1001, kiểm tra 12 hàng toàn mạng, từng giá trị của 12 hàng cảm biến so với API, 3 hàng đối chiếu, W3 đã phát và G07 đã lưu cùng mã. |
| [12 · Đọc lại và cô lập](../../../tests/runtime/lambda2_a18/e2e1/12-verify.json) | 88 tệp Raw khớp từng byte với nhật ký. Kiểm tra liên kết G08, Clean, bảy đầu ra, báo cáo và bốn dấu hoàn tất. Ba cổng thử 39092, 39093, 28879 đã đóng. |

**Theo dấu cảm biến 1001.** Partition 0, offset 271185, lúc 12 giờ 59 Madrid ghi 887 xe/giờ, 17% và 56 km/h. Ba số này đi qua W1, MySQL, API đến hàng đầu lịch sử trên giao diện. W2 bắt đầu lúc 12 giờ 45 có giá trị 1.116 xe/giờ, 19% và 49 km/h sau làm tròn. Mốc dự báo đầu lúc 13 giờ thuộc lượt `590e294e…` hiển thị 2.321,6 xe/giờ và 17,5%. Bài này kiểm tra truyền đúng kết quả mô hình, chưa đo sai số dự báo với thực tế.

**Lỗi phát hiện khi nghiệm thu.** [Lần đọc đầu](../../../tests/runtime/lambda2_a18/e2e1/web-25ba2523/status.json) còn trạng thái `queued` vì bộ gửi thử chưa kết thúc hàng đợi theo quy trình M15. Bộ lưu thử cũng chưa ghi thời điểm hoàn tất G07 cho M17. Dừng riêng phiên web đó. [Bước đối soát](dashboard.py) kiểm tra hash 28 phần từ hàng đợi với cả hai nơi nhận, cờ hoàn tất, dấu và manifest HDFS rồi mới xác nhận đã phát. Thời điểm G07 lấy từ biên bản xác minh. Không phát lại dữ liệu. Dựng lại MySQL và chạy lại API cùng Chrome trên cùng luồng.

## Phạm vi và phụ thuộc V1 còn lại

| Hạng mục | Điều đã kiểm tra và phần còn phụ thuộc |
|---|---|
| Flume | G08 lấy trực tiếp W2, G01 dùng hàm WebHDFS trong M02. [M00](../../../M00/stack.py#L39) vẫn truyền `--flume-stream`, [M16](../../../M16/worker.py#L59) có đường chuyển về [M02 gọi Flume](../../../M02/ingest_traffic.py#L159). |
| Sqoop | Dùng snapshot bất biến của P2 có nguồn `sqoop_daa556f2647ede7977bd2b0c`. [M03](../../../M03/import_sensors.py#L146) còn nhập bằng Sqoop. Chưa nghiệm thu việc cấp danh mục mới độc lập. |
| Pig và Oozie | SQL Hive/Tez và sổ việc cô lập đã chạy. M08 dùng lại hàm kiểm toán Python `verify_pig`. [M06](../../../M06/pig/analytics.py#L174) còn chạy Pig, [M07](../../../M07/control.py#L146) còn nộp Oozie. Chưa chứng minh timer tự đánh thức, chạy bù và phục hồi trên luồng mới. |
| Mã chạy, mô hình và Dashboard | Dùng bản đóng băng M00 cho môi trường, M12/M13 cho Kafka và schema sự kiện, M14 làm sạch, M15 qua `contract.legacy`, M16 lưu và ráp dữ liệu, M05/M08/M09/M10 cho hàm dùng chung, Hive và mô hình. M11 tiếp tục cung cấp phép tính, SQLite trung gian và HTML. API đọc MySQL V2. [M00](../../../M00/stack.py#L30) còn khởi động M11 và M17 cũ. |

Hai broker thử nối tiếp, các nhóm đọc chỉ định partition riêng, không commit offset vào broker dùng chung. Giữa các bước dùng nhật ký G01, cửa sổ và hàng đợi bền trong SQLite. Đây là phép thử chức năng theo chặng. Chưa chạy đồng thời toàn bộ worker, chưa thử rebalance, M09 phục hồi dữ liệu thiếu, khách ngoài dự án hoặc đổi tuyến thật. M17 dùng ảnh chụp cục bộ sau khi broker đã đóng nên có cảnh báo cũ, thiếu lag và một số thời lượng. Các bộ đếm chất lượng chưa xuất hiện trong dữ liệu W1 hiển thị dấu gạch. Nhãn “chờ làm sạch” của M13 là mô tả cố định của mẫu thô. Không dùng các nhãn đó để suy ra trạng thái hàng đợi.

**Bảo toàn.** GO-MO gốc ở trạng thái tắt khi kiểm tra. 248 tệp, kích thước và thời điểm sửa VHDX giữ nguyên. So [mốc đầu](../../../tests/runtime/lambda2_a18/e2e1/baseline.json) với bước 12, Kafka, NameNode, DataNode, Oozie và MySQL chung giữ PID và số lần khởi động lại bằng 0. Hai dịch vụ API chung vẫn tắt, hash `readers.json` không đổi. Giữ bằng chứng trong `/var/lib/gomo/v2/e2e1` (khoảng 2,2 GiB), HDFS `/gomo/v2/e2e1_18768066` và Hive `gomo_e2e1_18768066`. Không đo tác động lên tải sản xuất đang chạy.

## Kiểm tra lại

Từ thư mục gốc trên Windows, hai lệnh sau chỉ đọc bằng chứng và kiểm tra các trường hợp phải từ chối.

```powershell
python -B -m lambda2.p8.e2e.review e2e1
python -B -m unittest -v lambda2.p8.e2e.test_review
```

Để chạy phiên mới, dùng GO-MO-P0 đã sẵn sàng, giữ một phiên WSL của bản sao mở trong quá trình chạy. Kiểm tra `wsl.exe --list --verbose` để tránh xung đột với GO-MO. Cần HDFS, Hive/Tez, các phụ thuộc đã ghim của P2–P8, Node 24 và Chrome. Đổi mã nếu đã tồn tại. Mỗi bước dừng khi lỗi. Tệp `stop` tại thư mục phiên chặn bước kế tiếp và các điểm kiểm soát trong bước đang chạy.

```powershell
$run = 'e2e2'
python -B -m lambda2.p8.e2e.review $run --begin
if ($LASTEXITCODE) { throw 'Preflight' }
foreach ($step in 'ingest','stream','bus','archive','batch','dashboard','verify') {
    $limits = @('-p','MemoryMax=2400M')
    if ($step -eq 'dashboard') {
        $limits = @('-p','MemoryMax=3200M','-p','TemporaryFileSystem=/tmp:size=1600M,mode=1777','-p','InaccessiblePaths=/run/mysqld')
    }
    wsl.exe -d GO-MO-P0 -u root -- systemd-run --wait --pipe --collect --quiet --unit="gomo-$run-$step" --working-directory=/mnt/d/ML/BTLBigdata --setenv=WSL_DISTRO_NAME=GO-MO-P0 -p CPUQuota=150% -p MemorySwapMax=0 -p IOWeight=10 -p Nice=12 -p RuntimeMaxSec=900 @limits /bin/bash lambda2/p8/e2e/run.sh $run $step
    if ($LASTEXITCODE) { throw $step }
}
python -B -m lambda2.p8.e2e.review $run --save
```

Khi xuất hiện `Verified HTTP web-…`, chạy trong cửa sổ PowerShell thứ hai trong vòng 300 giây. Dùng đúng mã phiên và tên vừa in. Chrome chạy ẩn với hồ sơ tạm.

```powershell
$web = Read-Host 'Nhập tên web- vừa in'
node lambda2/p8/e2e/browser.mjs e2e2 $web
```
