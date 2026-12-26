# P6 · Diễn tập chuyển tuyến và quay lại

> Hồ sơ thử nghiệm trên P0 đã gỡ. [Vận hành V2 hiện tại](../../V2_CA_NHAN.md).

P6 thử đổi bộ đọc, theo dõi tiến độ từng nhóm và quay lại V1 nếu dữ liệu lệch. Bài 24 giờ bị gián đoạn. Kết quả rút gọn được ghi riêng.

## Các phép thử

| Mục | Cách kiểm tra | Kết quả |
| --- | --- | --- |
| Chuyển tuyến | [switch.py](switch.py) đổi bộ đọc, [catchup.py](catchup.py) kiểm tra đọc bù. | [Ma trận gốc](NGHIEM_THU.md) |
| Phục hồi | [faults.py](faults.py) tạo lỗi có kiểm soát. Kiểm tra phiên và offset sau khởi động lại. | [7 mục ngoài T06](NGHIEM_THU_NGOAI_T06.md) |
| T06 | Đối chiếu thời gian liên tục, nguồn điện và tiến độ. | [Lần gián đoạn](PHUC_HOI_P6F_P7E.md) |
| T07 | So độ trễ HTTP và thời gian sẵn sàng. | [Kết quả đo](T07.md) |
| Laptop | [Ba bài rút gọn](DE_XUAT_T06_LAPTOP.md) tách tải, thời gian thực và phục hồi. | [Kết quả rút gọn](NGHIEM_THU_RUT_GON.md) |

## Dừng thử và quay lui

Quyền phục vụ chính luôn ở V1. Khi cần dừng thử trước hạn, tạo tệp `stop` trong đúng thư mục bằng chứng của lượt P6. Trình phát kiểm tra trước phút tiếp theo, monitor ghi nhận phiên thiếu và dừng quan sát. Xác minh không còn tiến trình đang tạo dữ liệu trước khi đóng bản sao. Trong GO-MO-P0, kiểm tra `systemctl list-units 'gomo-v2-*'`. Dừng riêng API P2 bằng `bash lambda2/p2/api.sh stop` và M17 thử bằng `systemctl stop gomo-v2-p6-m17` khi đúng là dịch vụ do lượt này khởi động. Giữ DB, marker và log. Không dùng lệnh dừng toàn WSL hoặc dừng dịch vụ trên GO-MO gốc.
