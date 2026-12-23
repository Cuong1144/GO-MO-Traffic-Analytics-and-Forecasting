# Nghiệm thu GO-MO Lambda 2.0 · Đợt A ngày 18/12/2026

**Giữ V1 làm bản chính.** Máy chỉ có một ổ NVMe, ổ C và D cùng thuộc Disk 0. Chưa có bản sao ngoại vi và chưa có phép đo cảm biến trực tiếp. Theo [kế hoạch P0–P1](../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md), phạm vi nghiệm thu là môi trường sao chép. Không chuyển quyền công bố, không điều chỉnh retention hay reset offset.

## P0 · Phục hồi cục bộ đạt, chưa đủ điều kiện chạy trên luồng thật

GO-MO gốc ở trạng thái Stopped trước khi chụp. Không có PID, producer M13 hoặc người dùng trực tuyến để kiểm kê trên distro này. Các số đo dịch vụ bên dưới thuộc **GO-MO-P0**, bản sao đã phục hồi trên cùng máy. Cổng M11 của V1 phục hồi là 8767. Hồ sơ lịch sử chứng minh có luồng mô phỏng và Batch, chưa xác minh được phạm vi sử dụng hiện tại của từng chức năng.

| Hạng mục | Kết quả |
|---|---|
| [Nguồn và ổ đĩa](../tests/runtime/lambda2_a18/cold.json) | 248 tệp gồm mã chưa commit và hai checkpoint. Ổ gốc 19.768.803.328 byte, bản nén 8.655.038.166 byte. Đã đối chiếu SHA-256 ổ gốc, bản dùng để phục hồi và dữ liệu giải nén. |
| [Kiểm kê phục hồi](../tests/runtime/lambda2_a18/p0/restore.json) | 10 dịch vụ nền, 10 lịch Oozie, một lịch RUNNING. G01 ghép Flume cho sim_g01_20261213, danh mục riêng 12 ID. 5 DB SQLite qua Backup API và quick_check, 0 bản Raw chưa lưu, 0 bản đợi phát ở m14_queue và g05_out. Giữ 7 cửa sổ chưa kết thúc. |
| Lịch sử | 799.020 quan sát của sim_e2e_20261215 và ba phiên dự báo, mỗi phiên 53.268 điểm. Đã truy vấn M11 theo forecast_id và kiểm tra 12 chân trời. |
| MySQL và HDFS | 74 bảng Metastore và 2 bảng Sensors đều InnoDB. Kết xuất bằng single-transaction. Danh mục HDFS 6.866 mục gồm cả thư mục. Khôi phục từ ảnh đĩa chứa cả MySQL và HDFS. Chưa thử nhập riêng tệp SQL vào máy thứ hai. |
| [Kafka](../tests/runtime/lambda2_a18/p0/shutdown.json) | Mẫu cuối trước khi broker nhận SIGTERM ngày 16/12 lúc 00:13:57 khớp đủ 21 vị trí đã phục hồi. Bảy lỗi watermark xuất hiện sau tín hiệu dừng. Worker tự xác minh lại sau khi nhận partition, [M00 báo ready và hết cảnh báo](../tests/runtime/lambda2_a18/start2.json). |
| Hồi quy | [57 ca V1](../tests/runtime/lambda2_a18/unit.log) và [8 ca P0–P1](../tests/runtime/lambda2_a18/offline.log) đều đạt. |

### Đo trên V1 phục hồi

Các bộ ba là P50 / P95 / P99 tính bằng mili giây. n là số mẫu. Tốc độ đọc Raw tính từ lúc bắt đầu gửi tới khi quan sát cả G01 và G02 hết lag. W1 tính từ thời điểm đưa mẫu đầu tiên vào đường xử lý. Chi tiết tài nguyên, I/O, tăng trưởng log, tuổi mẫu M17 và các cửa sổ còn mở nằm trong từng tệp JSON.

| Tải | ACK callback | API lịch sử | W1 | Raw bản ghi/s |
|---|---|---|---|---:|
| [Mô phỏng](../tests/runtime/lambda2_a18/p0_1797588359797426402_sim.json) | 9,5 / 71,1 / 80,3 · n=3.840 | 5,1 / 82,2 / 82,2 · n=19 | 4.137 / 4.756 / 4.779 · n=31 | 756 |
| [Phát lại CSV](../tests/runtime/lambda2_a18/p0_1797589316713926150_csv.json) | 4,5 / 7,4 / 8,3 · n=17.672 | 5,6 / 8,0 / 9,5 · n=21 | Nguồn 15 phút | 2.585 |
| [Mô phỏng kèm M10](../tests/runtime/lambda2_a18/p0_1797589329591705479_batch.json) | 5,0 / 47,5 / 53,3 · n=3.840 | 6,0 / 54,4 / 54,4 · n=12 | 3.760 / 3.789 / 3.794 · n=31 | 1.136 |

Ba lượt trên đều hết lag và không lỗi API. Mô phỏng dùng 120 ID × 32 phút, còn mở phút cuối. M10 chuẩn bị Clean và suy luận 12 × 4.439 × 2, chưa đo toàn bộ workflow giờ. [Lượt CSV đầu](../tests/runtime/lambda2_a18/p0_1797588371358796852_csv.json) có khoảng cách 886,6 giây giữa hai mẫu theo đồng hồ hệ thống, sáu lần không đạt kiểm tra độ tươi, giữ riêng hồ sơ lỗi. Không dùng các lượt ngắn này để kết luận SLA 24 giờ.

## P1 · Đạt vòng đời trên bản sao

[Bản a4](../tests/runtime/lambda2_a18/release-a4.json) có 103 tệp đã xác minh. Mã nguồn, unit, PID lock, SQLite, topic, group, đường dẫn HDFS, tên database Hive và API 18767 tách khỏi V1. [Các giới hạn đọc từ systemd](../tests/runtime/lambda2_a18/check_1797589706064665610/limits.txt) trên M17 là 750 ms CPU mỗi giây, 1 GiB RAM, IOWeight 20. Đây là trọng số tương đối, không phải trần MB/s. Xem [quy trình](README.md) và [kết quả cuối](../tests/runtime/lambda2_a18/check_1797589706064665610/pass.json).

| Phép thử | Kết quả |
|---|---|
| Vòng đời | Chạy cả sáu chế độ. Gọi start live hai lần không đổi PID. Dừng view giữ M11 cho live. Dừng live giữ G02 cho full. Không dừng broker khi dừng V2. [Resume Batch](../tests/runtime/lambda2_a18/resume.json) giữ PID M17 và timer khi G01, M11 đều tắt. |
| Phát và đọc bù | 384 ACK cho 12 ID × 32 phút trên gomo.v2.traffic.raw. 372 quan sát đã chốt, phút cuối mở. [G08 đang tắt](../tests/runtime/lambda2_a18/check_1797589706064665610/08-status.json) có lag 6/14/4 và tuổi khoảng 5,24 giây. Sau tick, đủ 24 vị trí Kafka khớp SQLite và cuối log, G08 về chờ lịch. 72 bản W2 tích lũy từ ba lượt, gồm 24 bản lượt cuối. |
| Khởi động lại | Checksum của 372 quan sát và 24 vị trí giữ nguyên qua stop, start. G05 đang khởi tạo W3. G01–G07 có đúng PID và đủ ba partition khi chạy ổn định. |
| [Giả lập mất kết nối Hive](../tests/runtime/lambda2_a18/check_1797589706064665610/15-status---no-hive.json) | Cổng kiểm tra V2 chuyển sang cổng đóng. G07 báo suy giảm, full chưa sẵn sàng, nhánh trực tiếp và nhánh phục vụ dự báo vẫn báo sẵn sàng. Không dừng Hive thật. Lượt ngắn chưa tạo dự báo mới để kiểm tra G06 khi G07 lỗi. |
| Bảo toàn V1 phục hồi | [95 mẫu trong khoảng 104 giây](../tests/runtime/lambda2_a18/check_1797589706064665610/watch.json) không lỗi, [0 rebalance V1 trong log broker](../tests/runtime/lambda2_a18/check_1797589706064665610/broker.json). So [trước](../tests/runtime/lambda2_a18/check_1797589706064665610/before.json) và [sau](../tests/runtime/lambda2_a18/check_1797589706064665610/after.json) khớp PID 19 dịch vụ, 21 offset, đầu cuối topic, checksum phút, ba phiên dự báo và danh mục 3.598 tệp HDFS ngoài V2. Phép so HDFS dùng thông tin liệt kê tệp, chưa băm từng byte. |

Đã sửa lỗi broker chưa sẵn sàng ngay sau tạo topic, so sai thứ tự danh sách lỗi SQLite, cảnh báo G08 khi vừa khởi động và mẫu M17 bị lệch khi SQLite tiến trong lúc đọc Kafka. Mỗi lượt giữ hồ sơ riêng. Phiên a4 không còn các cảnh báo này. [Trước khi đóng bản sao](../tests/runtime/lambda2_a18/post-resume.json), V1 phục hồi ready và lag bằng 0. GO-MO chính vẫn tắt như ban đầu, GO-MO-P0 đã dừng, giữ dữ liệu và checkpoint. Còn khoảng 29,9 GiB trên D.

**Điều kiện còn thiếu trước khi dùng luồng thật** gồm bản sao đã xác minh trên thiết bị khác, xác nhận người dùng và tải trực tiếp, đo khả năng chạy chung với Batch đầy đủ và ngân sách lưu giữ. Trong lúc chờ chỉ tiếp tục bằng bản sao. P1 dùng SQLite, G08 lưu hàng đợi thử, chưa có MySQL phục vụ, ORC giờ hay công bố của V2.
