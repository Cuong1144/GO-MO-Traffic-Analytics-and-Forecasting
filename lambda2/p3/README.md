# P3 · Xử lý phút và hợp đồng W2

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

[Biên bản P3](NGHIEM_THU.md) · [Bản sao P0](../README.md) · [Kho tham chiếu P2](../p2/README.md)

P3 phát lại Raw đã xác minh, đối chiếu thống kê phút W1 và tạo khung W2 cho [dự báo](../p4/README.md) và [xử lý lô](../p5/README.md).

- `archive.py` kiểm chứng nguồn Raw P2 bằng SHA-256 và offset từng phân vùng. `transport.py` dùng M13 Raw v1 và G02 đóng băng, nhóm và topic riêng dưới `gomo.v2.<đợt>.`. Một worker giữ cả ba phân vùng. Chỉ phát vào topic của đợt thử. Worker G02 lưu dữ liệu, offset và hàng đợi trước khi commit Kafka.
- `ring.py` và `engine.py` giữ 60 phút UTC, tổng ngày Madrid và thống kê 5/15/30/60 phút cho mỗi ID và toàn mạng. Mẫu vắng có số nhận 0. Trung bình có số hợp lệ 0 trả về NULL. G03 ghi vòng đệm, offset và hàng đợi vào cùng giao dịch SQLite. Mỗi lô W1 gồm tiêu đề JSON và các mảng số nén. Dùng `ring.unpack` hoặc `ring.stats` để đọc.
- `sink.py` ghi các phần tối đa 32 KiB vào MySQL `gomo_p3.p3_part`, đọc lại rồi tạo bản ghi công bố duy nhất theo đợt, luồng, phút. View `p3_w1` chỉ trả các phần của phiên đã công bố. Dùng quyền đọc và nhập riêng của P2. Không thay con trỏ P2.
- `contract.py` đóng gói W2 schema 2 theo khóa luồng, cảm biến và mốc UTC đầu 15 phút. Bản ghi giữ đơn vị, thời lượng, cờ nguồn, lý do loại, số nhận, số hợp lệ, tổng trước làm tròn, độ phủ, giá trị mô hình, phiên bản metadata và mã băm. Đầu vào 15 phút đi qua một lần. G05 nhận hình chiếu schema 1 đã băm lại, G08 nhận đủ schema 2. `stream.py` chỉ phát W2 sau khi mẫu thử đạt.
- `policy.py` có các cờ riêng cho mốc tiến độ theo phân vùng, thời gian im lặng, hạn trực tiếp, khoảng chờ, độ phủ và cửa sổ thiếu. Dùng `switch` tại biên W2 đã chốt. Mốc kết thúc replay loại trừ phút cuối biên. M17 ghi phiên hiệu chỉnh W1/W2 riêng theo phiên cha, không ghi đè bản đã công bố. Đây là tính lại cửa sổ bị muộn trong vùng thử, chưa lan truyền sang các bản công bố về sau.

## Điểm kiểm tra

Đối chiếu tổng từng cửa sổ trong [ring.py](ring.py). Khi đổi định dạng W2 trong [contract.py](contract.py), kiểm tra cả G05 và G08.

## Quay lui

Ngừng phát thử và dừng các lệnh P3 đang chạy trong phiên riêng. Ghi tệp `finish` cho trình theo dõi, đợi nó kết thúc và kiểm tra V1 ở 8767 cùng 21 offset. Để quay lại chính sách mặc định tại biên 15 phút, dùng `switch(db,stream,boundary,Rules())`. Giữ DB, các topic, khóa và nhật ký để điều tra. Chỉ thu hồi dịch vụ tạm thuộc bản sao sau khi không còn công việc đang chạy. Không gọi lệnh dừng toàn WSL hay cụm chính.
