# P7 · Chuyển từng chức năng trên bản sao

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

[P7](exercise.py) thử chuyển lần lượt từng chức năng trên bản sao. [Sổ quyết định](ledger.py) ghi thứ tự để kiểm tra và quay lui. [Biên bản](NGHIEM_THU.md).

| Bước | Điều kiện được kiểm |
|---|---|
| Chuẩn bị | Kiểm tra bản sao, nhóm dịch vụ, M17, cổng, dung lượng, dữ liệu P6 và 60 phút đầu |
| M11 | Khớp từng khóa và tổng ngày, từng cửa sổ 5, 15, 30, 60 phút, HTTP qua biên giờ. Chốt 180 phút trước W3 |
| G06 | Dựng trục 12 khung, ghim checkpoint, so dự báo trực tiếp và bản lắp ghép qua M16, đọc lại phiên cũ |
| G07 | Ghim ID trong sổ, đọc ORC, đăng ký Hive rồi đăng ký lại, kiểm chứng marker và lưới. Kiểm tra đường đọc của 5 ID qua HTTP |
| Batch và M08 | Chuyển nguồn báo cáo và đối chiếu M11 cùng thế hệ, giữ phiên trước khi thiếu giờ, bù giờ trễ, ghép ngày Madrid |
| M03, G01, M07 | Đối chiếu snapshot, từng offset và nội dung Raw. Bốn timer riêng kiểm tra chạy bù và thử lại sau khi mất xác nhận |
| Quay lui | Đọc lại hai kho, đảo thứ tự trên bản sao sổ, thử đóng băng riêng đường sửa đổi, kiểm tra dịch vụ |

## Kiểm tra tính liên tục

Lệnh `status` đọc các mẫu phút, vị trí từng partition và SHA-256 thay vì chỉ lấy số phút cuối cùng. Mục `w1_check` kiểm tra thời điểm công bố tính từ mốc chuyển. Nếu phiên đã kết thúc, lệnh kiểm tra cả bằng chứng HTTP. Mục `supplemental` liệt kê kết quả lịch sử và khởi động lại. Lệnh `recheck` dựng sổ trong thư mục tạm, phát lại 14 quyết định đã ghi của `p7a` và so dữ liệu `p7day` với `p7proof`. Không khởi động WSL.

Ngày 09/01/2022 có đủ 4.418 cảm biến và 96 mốc cho mỗi cảm biến. [Bộ trích xuất](extract.py) quét toàn bộ tệp đầu vào với giới hạn tốc độ, ghi mã băm nguồn và ngày trích. [Bộ kiểm tra ngày](history_day.py) chuẩn hóa trường dữ liệu, kiểm tra khóa, ghi ORC vào vùng lịch sử riêng, chạy SQL báo cáo P5 trên Hive rồi đối chiếu bằng M08. [Bộ kiểm tra G07 và M07](confirm.py) dùng dữ liệu dự báo được tạo lại, sổ sao chép và marker riêng. Kết quả chi tiết nằm trong [biên bản](NGHIEM_THU.md).

Đây là diễn tập với kho dữ liệu và bộ đọc riêng. P7 tái dùng dữ liệu đã chốt P2–P6. Phần mở rộng W3 dịch nhãn thời gian của 4 khung có thật. Ngày mô phỏng dùng 3 giờ lặp 8 lần. Luồng kiểm chứng độc lập dùng 24 giờ khác nhau từ CSV, không thay thế thời gian quan sát. M03/G01/M07 kiểm chứng ranh giới, sổ chạy và marker trên dữ liệu đã lưu. Thử lỡ lịch bằng cách bỏ nhịp trong bộ quét riêng. Các timer, consumer và Dashboard dùng chung vẫn nguyên trạng. Ngay cả khi theo dõi đủ thời gian, vẫn cần T06 liên tục, dữ liệu đại diện và quyết định chuyển riêng trước khi công bố thật.
