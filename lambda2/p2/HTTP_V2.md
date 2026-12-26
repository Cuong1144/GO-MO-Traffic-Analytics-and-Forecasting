# Kiểm thử HTTP V2 trên GO-MO-P0 ngày 19/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

Bộ đọc HTTP thử trên cổng 28771 đạt ngưỡng sau khi nạp dữ liệu. Các số dưới đây so sánh p95 của bộ đọc thử với p99 của V1. [API M11 trong benchmark V2](../../benchmarks/README.md) được đo riêng.

| Truy vấn | Mẫu mỗi lượt trên cổng thử | P95 cổng 28771 (ms) | Ngưỡng P99 V1 (ms) | P95 cổng 18767 (ms) |
|---|---:|---:|---:|---:|
| Lặp, 1 yêu cầu | 60 | 6,73 / 6,58 | 9,11 / 10,10 | 22,22 / 22,31 |
| Lặp, 2 đồng thời | 120 | 12,75 / 11,73 | 32,88 / 22,14 | Không đo |
| Đổi cảm biến, 1 yêu cầu | 32 | 6,47 / 8,27 | 11,81 / 10,70 | 22,20 / 24,20 |
| Đổi cảm biến, 2 đồng thời | 64 | 10,96 / 13,87 | 13,80 / 20,88 | Không đo |

Cặp số theo thứ tự lượt 1 / lượt 2. Mỗi lượt dùng 32 cảm biến riêng. Hai yêu cầu đồng thời trong cùng cặp truy vấn cùng một cảm biến. Các cổng được đổi thứ tự, nghỉ 160 ms giữa các vòng. Chỉ đo một yêu cầu trên 18767 để giữ chỗ cho T06 trong giới hạn bốn kết nối tài khoản đọc. Chưa đo tải bão hòa hoặc nhiều thế hệ công bố liên tiếp với bộ đọc này.

[fast.py](fast.py) dùng lại giới hạn bộ nhớ và truy vấn của P6. Khi các nhánh đều dùng MySQL, API kiểm tra thế hệ đã công bố cho từng yêu cầu trên một kết nối dùng lại. Dữ liệu SQL chỉ được tái sử dụng trong cùng thế hệ. Nếu thiếu một phần, bộ đọc mở giao dịch chỉ đọc nhất quán và kiểm tra lại thế hệ. Khi kết nối lỗi, bộ đọc xóa bộ đệm và trả lỗi. M11 tính lại tuổi dự báo và các mốc tương lai. M13 và M17 vẫn được đọc ở mỗi lần trả lời.

Phiên thử nạp trước một luồng ở thế hệ 2 trong 6,13 giây tính cả khởi động. Đỉnh bộ nhớ của tiến trình đọc là 60.316 KiB. Trong 619 lần đọc kể cả đối chiếu và kiểm tra độ mới, 591 lần dùng đủ dữ liệu đã lưu. Trước khi đo, bộ thử đối chiếu 64 phản hồi trạng thái trên 17 luồng, 9 mã dự báo và các trường hợp biên, cùng 5 yêu cầu trang và mã lỗi. M17 được kiểm tra riêng về độ mới, cảnh báo và số phân vùng. PID của 25 dịch vụ và cấu hình chọn nguồn giữ nguyên.

## Thử đổi thế hệ, mất kết nối và quay lui trên dữ liệu phát lại

[Bài thử nâng cao](http_drill.py) dùng bộ đọc PublishedReader trong quy trình P6 với MySQL riêng không mở TCP, hai kho SQLite riêng và cổng localhost 28871–28873. Dịch vụ systemd đặt giới hạn CPU 75%, RAM 1.850 MiB, không dùng swap. Thư mục tạm nằm trên tmpfs riêng, socket MySQL chung bị ẩn. Bằng chứng ghi vào thư mục mới. Từng lần chạy dùng một mã riêng. Không dùng cùng lúc với bài P6 khác cần các cổng này.

- Lần lượt công bố mốc phút 176 đến 180. So từng bảng với SQLite, đọc qua HTTP trước và sau khi nạp lại bộ đệm. Nạp lại chủ động là thao tác của bộ thử. Chưa đo tự động nạp lại trên cổng 18767.
- Với yêu cầu đang xử lý, kiểm tra phản hồi vẫn thuộc tuyến cũ. Từ chối quay lui khi V1 thiếu phút hoặc ID dự báo. Chỉ quay lại V1 khi hai bên khớp. Khởi động lại bộ đọc và kiểm tra lại cả hai ID.
- Ngắt duy nhất kết nối đọc của MySQL tạm sau khi bộ đệm đã nóng. Yêu cầu đầu trả 503 và xóa bộ đệm. Yêu cầu sau phải tự kết nối và khớp lịch sử. Lỗi 503 được chủ động tạo trong bài riêng, tách khỏi chuỗi đo liên tục.
- Tính lại P95 của bộ đọc thử và P99 của V1 trên 60 mẫu đơn và 120 mẫu đồng thời. Báo riêng độ trễ lần đầu ngay sau mỗi thay đổi. Không suy rộng ngưỡng khi đã nạp sang mọi yêu cầu lạnh.

P95 khi dữ liệu đã nạp đạt 6,57 và 11,18 ms, dưới P99 V1 tương ứng 7,35 và 18,32 ms. Bốn lần đầu đọc dữ liệu mới mất 17,81–23,14 ms. P95 qua cổng định tuyến trong suốt lần chuyển đạt 86,05 ms. Số này bao gồm giai đoạn công bố và nạp lại dưới giới hạn tài nguyên. Cần đo riêng và giảm độ trễ đường này trước khi kết luận hiệu năng đầu cuối. Cổng 18767 chưa đổi bộ đọc.
