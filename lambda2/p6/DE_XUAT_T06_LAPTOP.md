# Nghiệm thu rút gọn trên GO-MO-P0 từ ngày 20/12/2026

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

Đề xuất tách bài thử kéo dài thành ba phép kiểm có thể chạy trên laptop. [Biên bản kết quả](NGHIEM_THU_RUT_GON.md) ghi riêng phần đạt và giới hạn.

## Ba bài có thể chạy riêng

| Bài | Cách làm | Điều kiện đạt trên bản sao |
|---|---|---|
| A. Một ngày dữ liệu | Phát lại 1.440 phút của [bộ thử hiện tại](traffic.py) ở tốc độ mục tiêu 30–45×. Nguồn 180 phút được dịch thời gian tám vòng, giữ đủ 4.439 cảm biến. | Đúng 6.427.672 bản ghi Raw, 6.392.160 khóa phút, 96 W2 và 85 ID G06 duy nhất. Đủ 53.268 điểm mỗi ID. Khớp V1/V2 từng cửa sổ, tổng ngày và vị trí, qua ngày Madrid, không thiếu hoặc cộng trùng. Ghi P95 trên 85 dự báo và chỉ rõ tải phát lại. |
| B. Một giờ theo đồng hồ thật | Nạp nhanh 165 phút đầu tương ứng 11 W2. Bắt đầu đồng hồ mới, chạy 60 phút tiếp theo ở 1× qua biên giờ. Nếu có thể dùng chung nguồn thử với P7 thì vẫn phải đo độc lập hai đường. | Có đủ 3.600 giây liên tục, 60 mẫu W1, bốn lần G06 cách nhau 15 phút. W1 P95 dưới 5 giây, từng lần G06 dưới 15 giây. Ghi cả bốn số đo vì bốn mẫu quá ít để suy rộng P95. Không lỗi M17, không có khoảng trống HTTP trên 60 giây hoặc giám sát trên 90 giây. Kiểm tra 45 vị trí, không tích lũy tồn đọng, về 0 khi chốt. |
| C. Phục hồi từ điểm lưu | Chỉ ngắt tiến trình thử riêng ở ranh giới đã biết và khi chưa commit. Khởi động lại từ điểm lưu, phát lại phần chưa xác nhận. | Đối chiếu với một lượt không ngắt trên cùng dữ liệu. So khóa, checksum, ID, vị trí từng partition, tổng ngày và lịch sử. Không mất sự kiện, không cộng lặp. Ghi thời gian khởi động và thời gian xử lý bù riêng. |

Bài A dùng lịch phát 45×, tối thiểu khoảng 32 phút. Thời gian thực tăng khi phải chờ đĩa, phát sinh 85 dự báo hoặc nạp dữ liệu. Chỉ SQLite của bài phát nhanh dùng synchronous=NORMAL, giữ nguyên thiết lập bền vững ở B, C và dịch vụ đang chạy. B dùng đồng hồ thời gian thực cho mốc phút, đồng hồ đơn điệu cho độ trễ xử lý, không ghép thời lượng trước và sau khi ngủ. Nếu B bị gián đoạn, chạy lại riêng B từ đầu, gồm cả bước nạp trước. Mỗi lần thăm dò kiểm tra cả hai API và M17, cách nhau tối đa 60 giây trong cửa sổ đo.

- Giữ W1 đủ một giờ, bốn lần G06, G07/Hive, các bài M03, G01, M07 và kiểm tra quay lui. W1 p7e đã dừng ở 54/60, không lấy thêm sáu mẫu để chốt.

- Bài quan sát P8 trên bản sao dùng tối thiểu 30 phút trong cửa sổ B. Kiểm tra thêm đổi ngày ở A, phục hồi ở C, thử tải HTTP, lịch sử và đường quay lui. Không ghi nhận đây là quan sát sau chuyển thật.

- Các bài ngắn không chứng minh rò rỉ bộ nhớ sau nhiều giờ, độ ổn định suốt đêm, hành vi theo lịch thực hoặc tuổi dữ liệu ngoài thời gian đo. Không quy đổi 24 giờ dữ liệu thành 24 giờ vận hành.
