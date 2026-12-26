# P2 · Raw, Sensors và kho phục vụ M11

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

[Biên bản P2](NGHIEM_THU.md) · [Thử HTTP](HTTP_V2.md) · [Luồng V2](../../PHAN_RA_KIEN_TRUC_GO_MO.md)

P2 kiểm tra khả năng phục hồi dữ liệu gốc, danh mục cảm biến và kho đọc cho dashboard trước khi chuyển xử lý phút sang P3.

- G01 của a4 đọc topic `gomo.v2.traffic.raw` với nhóm riêng và ghi `/gomo/v2/raw`. Phép phát lại lịch sử giữ offset gốc qua M16, ghi riêng vào `/gomo/v2/p2/raw`. Các phép so Kafka dùng gán phân vùng thủ công, không commit. G01 V1 giữ nhiệm vụ bàn giao.
- M03 tạo snapshot theo SHA-256 ở `/gomo/v2/p2/sensors`. Hàm `read(version)` kiểm tra mã nội dung. Khi mở W3, dùng giá trị trả về từ `pin(db,stream,origin,version)` cho mọi lần đọc của cửa sổ đó. Khóa thời gian tính theo UTC. Khoảng hiệu lực theo quy ước [đầu, cuối), lịch theo Europe/Madrid. Không tự suy diễn lịch khi nguồn thiếu thông tin.
- Trình nhập dùng SQLite Backup API, kiểm tra mốc P0, ghép lịch sử HDFS, đọc bù G03 V2 và lấy lại ảnh SQLite nếu V1 tiến mốc. Marker mới được ghép ở lần chốt cuối. Marker mất hoặc đổi, sai checksum, xung đột nguồn và sai khác khi đọc ngược MySQL đều chặn công bố. Dữ liệu phát sinh sau mốc thuộc lần nhập kế tiếp. Tác vụ `history.enrich` đọc M08 trong lúc nhập, không gọi từ HTTP.
- Mỗi lần nạp tạo một phiên hoàn chỉnh, giữ phiên cũ. Chạy một trình nhập, ghi theo lô 1.500 dòng và hạ ưu tiên CPU, I/O. Cần kiểm tra dung lượng trước khi lặp lại. Mật khẩu chỉ ở `/var/lib/gomo/v2/p2/*.secret` trong bản sao. Không chia sẻ ảnh đĩa, tệp bí mật hay SQLite. API dùng tài khoản chỉ đọc và hạ quyền xuống gomo.
- M11 V2 đọc từ view MySQL hoặc bản SQLite cùng mốc. Dữ liệu bổ sung có thứ tự riêng để bảo toàn lựa chọn mặc định V1. M13 và M17 đọc tệp V2 đang cập nhật. Cấu hình hỗn hợp khác phiên trả 503. Sau lần nhập mới, khởi động lại riêng API thử trước khi dùng SQLite. Không mở đồng thời M11 a4 và API P2 trên 18767.

## Khi kiểm tra lại

Theo dõi offset ở [raw.py](raw.py), phiên bản danh mục ở [catalog.py](catalog.py) và trạng thái công bố ở [publication.py](publication.py). Nếu lần nạp mới chưa hoàn tất, giữ phiên đọc cũ.

## Quay lui

Khi gián đoạn trước lúc công bố, phiên đang nạp chưa xuất hiện trong view. Dừng bộ đọc thử, giữ DB, nhật ký, checkpoint và offset để kiểm tra. Xác minh V1 vẫn phục vụ trước khi thu hồi môi trường tạm.
