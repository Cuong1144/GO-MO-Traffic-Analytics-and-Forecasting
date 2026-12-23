# Nghiệm thu Lambda 2.0 trên LAB ngày 23/12/2026

**HOLD**. Giữ định tuyến hiện tại. Các phép thử dưới đây dùng bản cơ sở 2469229 và công cụ trong thư mục này. Biên nhận thô ở tests/runtime/lab trên máy thử.

## Khởi động và phục hồi

LAB dùng Ubuntu 22.04, đĩa riêng và mạng r1isolated chỉ có loopback. Máy dùng chung nhân và RAM WSL2, nhận phần mềm và danh mục P2 đã kiểm SHA từ P0. Đã kiểm tra 13 unit gồm HDFS, YARN, HistoryServer, MySQL, Hive Metastore, HiveServer2, Kafka và bốn unit P8. Chưa xác nhận cài đặt độc lập chỉ từ Git.

Khi bật lại API, tên unit đọc cũ gây lỗi 503. Sau khi áp dụng reader_slots.py riêng trên LAB, restart_check.sh kiểm tra trước và sau một lần restart. Mỗi lần có đúng một reader, cùng mã dự báo, 53.268 điểm và 3 giờ khớp. Cần đưa sửa đổi qua quy trình đóng gói và nghiệm thu lại trước khi áp dụng ngoài LAB.

## Tải và Batch

- e2e3955 chạy tăng tốc 180 phút mô phỏng × 4.439 cảm biến. Kafka xác nhận 799.020 bản ghi, HDFS có 88 tệp thô. M07 chạy 4 tác vụ, M08 đối chiếu Hive/Tez khớp 3 giờ. M17 có 97 mẫu, 14 mẫu khi Batch chạy, theo dõi 24 vị trí V2, lag cuối bằng 0. API p95 đạt 26,96 ms trên 30 lần gọi.
- hive2.log dùng 53.016 dòng Madrid ngày 02/01/2022, chu kỳ 15 phút. Lượt đầu dừng do ngưỡng RAM. Lượt đạt tạm dừng timer, API, HistoryServer và broker thường trực của LAB, dùng KRaft riêng. Đã bật lại các unit sau thử. Trong 58,694 giây, Hive/Tez khớp 17.672 dòng mỗi giờ trong 3 giờ. M17 lấy 12 mẫu trên 45 vị trí, 8 vị trí trống, lag từ 53.016 trong Batch về 0. Hai bộ nhóm chạy tuần tự cùng mã, khớp lưới dự báo và ID khi cố định thời điểm. Chưa chứng minh hai phiên bản độc lập chạy song song.

## Hai điều kiện còn mở

1. [Nguồn Madrid](https://informo.madrid.es/informo/tmadrid/pm.xml) trả 12/12 mẫu hợp lệ khi đọc mỗi 60 giây nhưng chỉ có 3 mốc, cách nhau 300 giây. Khớp 4.268/4.439 ID, thiếu 171, chỉ 287 ID khớp có tốc độ. Cần nguồn đo gốc 60 giây có thời gian và ánh xạ cảm biến, sau đó chạy lại toàn tuyến với Batch và M17 cùng hoạt động. Không nhân bản mẫu để lấp phút.
2. Trong 20 lần quan sát P0 chỉ thấy kết nối nội bộ MySQL và HDFS, chỉ số Hive bằng 0. Không thấy cấu hình liên quan trong 222 tác vụ, 326 dịch vụ và 3 DSN Windows. GO-MO đang tắt, thiếu nhật ký truy cập từ máy ngoài và xác nhận của chủ ứng dụng. Cần đối chiếu các ứng dụng, lịch đọc, quyền, schema và kết quả truy vấn trong một chu kỳ sử dụng thực trước chuyển tuyến.

Sau khi dừng riêng LAB, P0 giữ nguyên PID worker, feed và API, số lần tự khởi động lại bằng 0, hàng đợi và dự báo không đổi. 45/45 vị trí Kafka giữ nguyên offset và lag bằng 0 giữa hai lần kiểm tra cách nhau khoảng 426 giây.
