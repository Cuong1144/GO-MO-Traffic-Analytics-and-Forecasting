# Nghiệm thu P2 trên GO-MO-P0 · 18/12/2026

**Đạt 5 bước trên bản sao** theo [kế hoạch chuyển đổi 2.0](../../KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md). M11 V1 ở cổng 8767 giữ vai trò phục vụ trong suốt phép thử. M11 V2 chỉ mở cục bộ ở cổng 18767. Không chuyển quyền ghi, không đổi nguồn của V1.

| Bước | Kết quả đã kiểm tra | Bằng chứng cục bộ |
|---|---|---|
| P2.1 · G01 Raw | Từ kho lịch sử, phát lại 803.459 bản ghi theo offset gốc của 3 phân vùng. Đọc ngược HDFS và so với nhật ký. Có 799.020 khóa duy nhất, 4.439 lần gửi lại, 0 xung đột. Hai đợt Kafka V2 riêng có 768 bản ghi. Khóa Kafka, byte, offset, 6 tệp và checksum khớp. G01 V2 không bàn giao cho Flume. | [Lịch sử](../../tests/runtime/lambda2_a18/p2/01-raw.json) · [Kafka](../../tests/runtime/lambda2_a18/p2/broker-raw.json) |
| P2.2 · M03 Sensors | Hai snapshot 100 và 5.258 ID khớp Sqoop. Nội dung lặp giữ nguyên mã, đọc lại được bản cũ. Ghép 70.688 dòng trong bốn giờ đầu 01/01/2022 không lệch hoặc thiếu ID. Đã thử ghim cùng cửa sổ W3 và đổi phiên ở cửa sổ tiếp theo. Dữ liệu hiệu lực nguồn là unknown, biên đầu đóng và cuối mở được thử bằng dữ liệu dựng. | [Danh mục](../../tests/runtime/lambda2_a18/p2/02-catalog.json) · [Thử hồi quy](../../tests/runtime/lambda2_a18/p2/regression.json) |
| P2.3 · MySQL | 16 bảng InnoDB và 14 view. Tài khoản đọc tối đa 4 kết nối, tài khoản nhập tối đa 2. Sáu truy vấn vượt quyền đều bị từ chối. Bảng hiệu chỉnh chưa có bản ghi nguồn. | [Cấu trúc và quyền](../../tests/runtime/lambda2_a18/p2/03-schema.json) |
| P2.4 · Lịch sử và đọc bù | Kiểm tra 73 marker HDFS, nhập 70 và đối chiếu 3 phiên dự báo trùng Kafka trước khi bỏ qua. Giữ đủ 9 ID cũ. Từ mốc P0 286 lô đến 348 lô V1 phục hồi, so lại 5 bảng. Mỗi lần nạp có thêm 31 phút đã đóng × 12 cảm biến từ Kafka V2. Lặp lại phần đọc bù không thêm dòng. | [Mốc chốt](../../tests/runtime/lambda2_a18/p2/cut-1797591865411487456.json) · [Phiên 1](../../tests/runtime/lambda2_a18/p2/gen1/04-sync.json) · [Phiên 2](../../tests/runtime/lambda2_a18/p2/04-sync.json) |
| P2.5 · M11 | Đợt đầu 248 lượt so sánh, đợt sau 256 lượt với 8 cấu hình, 17 luồng số đo và 9 dự báo. Có 12 mốc mỗi dự báo, 3 giờ so M08 lệch 0. Đã thử bộ lọc, mã lỗi 400, 404, 503 và phục hồi, giờ Madrid, W3, M13, 24 vị trí M17 V2. HTML giống V1. Chrome hiển thị kết nối, số đo, M13 và W3. Bộ lọc được nghiệm thu qua HTTP. | [API 1](../../tests/runtime/lambda2_a18/p2/gen1/05-api.json) · [API 2](../../tests/runtime/lambda2_a18/p2/05-api.json) |

### Công bố và bảo toàn V1

- Lần nạp thứ hai đọc lại từng dòng 14 bảng trước khi công bố. Có 567 lô phút, 828.737 quan sát, 6.880 dòng tổng hợp, 479.412 điểm dự báo, 108 dòng theo chân trời và 4 kết quả giờ. Mỗi đợt chỉ chốt 31/32 phút theo quy tắc hiện hành. Phút cuối chưa đóng vẫn có trong Raw. Bước thử công bố sớm bị chặn. Trong [43 lần lấy mẫu](../../tests/runtime/lambda2_a18/p2/publication.json), luồng mới chỉ xuất hiện sau khi chuyển từ phiên 1 sang 2.
- Lần kiểm tra G01 đầu sau khi khởi động còn lag. Đã thay chờ cố định bằng kiểm tra độ mới M17, offset cục bộ, offset Kafka và lag của cả ba phân vùng. Chạy lại đạt.
- [530 mẫu trong 1.163 giây](../../tests/runtime/lambda2_a18/p2/06-audit.json) không có lỗi. Khoảng cách lớn nhất giữa hai mẫu là 6,34 giây. PID 19 dịch vụ giữ nguyên, broker không ghi nhận tái cân bằng của 7 nhóm V1. Cả 21 vị trí có lag 0. [Trước](../../tests/runtime/lambda2_a18/p2/before.json) và [sau khi dừng V2](../../tests/runtime/lambda2_a18/p2/after.json) khớp thành viên nhóm, offset, checksum phút và dự báo. [Trạng thái cuối V1 phục hồi](../../tests/runtime/lambda2_a18/p2/final.json) sẵn sàng.
- GO-MO gốc tắt từ trước phép thử. [Đối chiếu bản gốc](../../tests/runtime/lambda2_a18/p2/original.json) gồm SHA-256 của 248 tệp và kích thước, thời điểm sửa ổ VHDX. Không băm lại toàn bộ ổ gốc trong P2.

### Phạm vi kết luận

Dữ liệu lớn đi từ kho Raw lịch sử. Hai lô Kafka mới là mô phỏng trên topic V2. Các tình huống bổ sung hoặc rút marker trong khi nhập được mô phỏng riêng. Không có phép đo với cảm biến trực tiếp, tải Batch đầy đủ đồng thời hoặc đợt chạy 24 giờ. Ghim danh mục được kiểm tra ở M03, chưa đổi worker dự báo V1. Các điều kiện về bản sao ngoài thiết bị và tải thật ở P0 vẫn còn. Giữ kho thử và các mốc để đối chiếu. [Cách chạy và quay lại](README.md).
