# P8 · Diễn tập trên bản sao GO-MO-P0

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

P8 kiểm tra việc xử lý số đo mới từ Kafka đến dashboard, khả năng tự chạy lô và phục hồi sau gián đoạn. Mã [e2e](e2e/) vẫn được dùng trong [V2](../../PHAN_RA_KIEN_TRUC_GO_MO.md).

| Phần | Cần kiểm tra | Hồ sơ |
| --- | --- | --- |
| Chuẩn bị | Phụ thuộc còn lại của V1, tải và điều kiện dừng | [Kịch bản](KICH_BAN.md) · [Kiểm kê](NGHIEM_THU.md) |
| Thử tải | Kích thước lô, nén Kafka, ORC, CPU và bộ nhớ | [Kết quả](NGHIEM_THU_RUT_GON.md) |
| Đường đọc | Đối chiếu G08, M03 và kết quả theo giờ | [Phụ thuộc](NGHIEM_THU_PHU_THUOC.md) |
| Toàn tuyến | Từ M13 đến M11, kiểm tra dự báo và Batch | [e2e1](e2e/NGHIEM_THU.md) |
| Tự động | Nhập Sensors, lịch M07 và giám sát M17 | [e2e2](e2e/NGHIEM_THU_TU_DONG.md) |
| Dịch vụ | Hàng đợi, phục hồi và chuyển quyền | [Resident](resident/README.md) |

Khi thay đổi đường chạy hiện tại, đối chiếu [định tuyến](e2e/live.py), [điều kiện nghiệm thu](e2e/acceptance.py) và [kiểm thử LAB](../../tests/cleanlab/README.md).
