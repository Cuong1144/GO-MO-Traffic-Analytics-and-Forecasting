# Nghiệm thu GO-MO Lambda 2.0 · Đợt A ngày 18/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../V2_CA_NHAN.md).

Ngày 18/12/2026, nhóm thử nghiệm khôi phục V1 trên bản sao cục bộ và kiểm tra dịch vụ V2 độc lập. Hai phân vùng C và D dùng chung ổ vật lý nên bản sao chưa bảo vệ được trước lỗi toàn ổ.

## P0 · Phục hồi cục bộ đạt, chưa đủ điều kiện chạy trên luồng thật

| Hạng mục | Kết quả |
|---|---|
| Nguồn và ổ đĩa | 248 tệp gồm mã chưa commit và hai checkpoint. Ổ gốc 19.768.803.328 byte, bản nén 8.655.038.166 byte. Đã đối chiếu SHA-256 ổ gốc, bản dùng để phục hồi và dữ liệu giải nén. |
| Kiểm kê phục hồi | 10 dịch vụ nền, 10 lịch Oozie, một lịch RUNNING. G01 ghép Flume cho sim_g01_20261213, danh mục riêng 12 ID. 5 DB SQLite qua Backup API và quick_check, 0 bản Raw chưa lưu, 0 bản đợi phát ở m14_queue và g05_out. Giữ 7 cửa sổ chưa kết thúc. |
| Lịch sử | 799.020 quan sát của sim_e2e_20261215 và ba phiên dự báo, mỗi phiên 53.268 điểm. Đã truy vấn M11 theo forecast_id và kiểm tra 12 chân trời. |
| MySQL và HDFS | 74 bảng Metastore và 2 bảng Sensors đều InnoDB. Kết xuất bằng single-transaction. Danh mục HDFS 6.866 mục gồm cả thư mục. Khôi phục từ ảnh đĩa chứa cả MySQL và HDFS. Chưa thử nhập riêng tệp SQL vào máy thứ hai. |
| Kafka | Mẫu cuối trước khi broker nhận SIGTERM ngày 16/12 lúc 00:13:57 khớp đủ 21 vị trí đã phục hồi. Bảy lỗi watermark xuất hiện sau tín hiệu dừng. Worker tự xác minh lại sau khi nhận partition, M00 báo ready và hết cảnh báo. |
| Hồi quy | 57 ca V1 và 8 ca P0–P1 đều đạt. |

## P1 · Đạt vòng đời trên bản sao

| Phép thử | Kết quả |
|---|---|
| Vòng đời | Chạy cả sáu chế độ. Gọi start live hai lần không đổi PID. Dừng view giữ M11 cho live. Dừng live giữ G02 cho full. Không dừng broker khi dừng V2. Resume Batch giữ PID M17 và timer khi G01, M11 đều tắt. |
| Phát và đọc bù | 384 ACK cho 12 ID × 32 phút trên gomo.v2.traffic.raw. 372 quan sát đã chốt, phút cuối mở. G08 đang tắt có lag 6/14/4 và tuổi khoảng 5,24 giây. Sau tick, đủ 24 vị trí Kafka khớp SQLite và cuối log, G08 về chờ lịch. 72 bản W2 tích lũy từ ba lượt, gồm 24 bản lượt cuối. |
| Khởi động lại | Checksum của 372 quan sát và 24 vị trí giữ nguyên qua stop, start. G05 đang khởi tạo W3. G01–G07 có đúng PID và đủ ba partition khi chạy ổn định. |
| Giả lập mất kết nối Hive | Cổng kiểm tra V2 chuyển sang cổng đóng. G07 báo suy giảm, full chưa sẵn sàng, nhánh trực tiếp và nhánh phục vụ dự báo vẫn báo sẵn sàng. Không dừng Hive thật. Lượt ngắn chưa tạo dự báo mới để kiểm tra G06 khi G07 lỗi. |
| Bảo toàn V1 phục hồi | 95 mẫu trong khoảng 104 giây không lỗi, 0 rebalance V1 trong log broker. So trước và sau khớp PID 19 dịch vụ, 21 offset, đầu cuối topic, checksum phút, ba phiên dự báo và danh mục 3.598 tệp HDFS ngoài V2. Phép so HDFS dùng thông tin liệt kê tệp, chưa băm từng byte. |

**Điều kiện còn thiếu trước khi dùng luồng thật** gồm bản sao đã xác minh trên thiết bị khác, xác nhận người dùng và tải trực tiếp, đo khả năng chạy chung với Batch đầy đủ và ngân sách lưu giữ. Trong lúc chờ chỉ tiếp tục bằng bản sao. P1 dùng SQLite, G08 lưu hàng đợi thử, chưa có MySQL phục vụ, ORC giờ hay công bố của V2.
