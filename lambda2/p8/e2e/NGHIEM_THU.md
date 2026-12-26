# Lambda 2.0 từ dữ liệu mới đến Dashboard

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../../V2_CA_NHAN.md).

**20/12/2026 · GO-MO-P0 · e2e1 · Đạt 12/12 bước rút gọn · Giữ nguyên tuyến V1**

Đây là mốc e2e1. [Phiên e2e2](NGHIEM_THU_TU_DONG.md) bổ sung M03 trực tiếp, lịch tự động M07 và M17 theo dõi cả tám nhóm trong lúc xử lý.

| Bước và bằng chứng | Kết quả |
|---|---|
| 01 · M13 | Kafka riêng xác nhận 799.020 sự kiện, 40,19 giây gồm khởi tạo broker. |
| 02 · Kafka | Đọc từ offset 0, ba vị trí tiếp theo là 272.700, 272.700 và 253.620. |
| 03 · G01 | Lưu đủ 180 phút lên HDFS. Mỗi phút đủ 4.439 ID phân biệt. |
| 04 · G02–G04 | Làm sạch nhật ký G01, đóng gói rồi đọc lại W1, thử gửi trùng phút cuối. Đủ 180 W1 và 12 khung W2 với 53.268 khóa. P95 riêng phần cập nhật W1 là 1,85 giây. |
| 05 · G05, G06, G08 | G05 và G08 đọc W2 riêng và so từng thông điệp. Mô hình chạy một lượt sau 11 khung tích lũy, mất 856,8 ms. G06 và G07 nhận cùng 28 phần, ráp khớp 53.268 điểm. |
| 06 · G07 | Đọc lại ORC/Snappy khớp bảng dự báo. Hive trả 53.268 dòng cùng mã. Xác minh `_FORECAST_READY` và manifest. |
| 07 · G08 và Clean | 17.756 khóa mỗi giờ. Đọc lại ORC có phiên bản danh mục và thông tin nguồn W2. |
| 08 · Hive/Tez, M06–M08 | Kiểm tra bảy đầu ra và bốn dấu hoàn tất gồm ba giờ và tổng của ba giờ. Quét lặp không sinh việc trùng. Đối chiếu từng giờ đều đủ 60/60 phút, chênh lệch 0 lượt xe. |
| 09 · MySQL | So từng dòng của 14 bảng với SQLite trước khi công bố thế hệ 1 trên máy chủ tạm. Hai bảng không có dữ liệu là cấu hình nguồn và hiệu chỉnh muộn. |
| 10 · API V2 | 30 yêu cầu sau khởi động, ba luồng gọi luân phiên hai cảm biến, P95 26,52 ms. ID cảm biến sai trả 400. Mã dự báo không tồn tại không trả lượt khác. Đây là mẫu nhỏ có bộ nhớ đệm, chưa đo tải sản xuất. |
| 11 · Chrome | Mở đúng HTML M11, đổi 1001 → 1002 → 1001, kiểm tra 12 hàng toàn mạng, từng giá trị của 12 hàng cảm biến so với API, 3 hàng đối chiếu, W3 đã phát và G07 đã lưu cùng mã. |
| 12 · Đọc lại và cô lập | 88 tệp Raw khớp từng byte với nhật ký. Kiểm tra liên kết G08, Clean, bảy đầu ra, báo cáo và bốn dấu hoàn tất. Ba cổng thử 39092, 39093, 28879 đã đóng. |

## Phạm vi và phụ thuộc V1 còn lại

| Hạng mục | Điều đã kiểm tra và phần còn phụ thuộc |
|---|---|
| Flume | G08 lấy trực tiếp W2, G01 dùng hàm WebHDFS trong M02. [M00](../../../M00/stack.py#L39) vẫn truyền `--flume-stream`, [M16](../../../M16/worker.py#L59) có đường chuyển về [M02 gọi Flume](../../../M02/ingest_traffic.py#L159). |
| Sqoop | Dùng snapshot bất biến của P2 có nguồn `sqoop_daa556f2647ede7977bd2b0c`. [M03](../../../M03/import_sensors.py#L146) còn nhập bằng Sqoop. Chưa nghiệm thu việc cấp danh mục mới độc lập. |
| Pig và Oozie | SQL Hive/Tez và sổ việc cô lập đã chạy. M08 dùng lại hàm kiểm toán Python `verify_pig`. [M06](../../../M06/pig/analytics.py#L174) còn chạy Pig, [M07](../../../M07/control.py#L146) còn nộp Oozie. Chưa chứng minh timer tự đánh thức, chạy bù và phục hồi trên luồng mới. |
| Mã chạy, mô hình và Dashboard | Dùng bản đóng băng M00 cho môi trường, M12/M13 cho Kafka và schema sự kiện, M14 làm sạch, M15 qua `contract.legacy`, M16 lưu và ráp dữ liệu, M05/M08/M09/M10 cho hàm dùng chung, Hive và mô hình. M11 tiếp tục cung cấp phép tính, SQLite trung gian và HTML. API đọc MySQL V2. [M00](../../../M00/stack.py#L30) còn khởi động M11 và M17 cũ. |

[Trình chạy theo chặng](rehearse.ps1) · [Xác minh](verify.py)
