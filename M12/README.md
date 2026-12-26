# M12 · Hạ tầng Kafka trên GO-MO

> V2 tạo cụm KRaft riêng theo lượt, gồm 8 nhóm đọc và 24 vị trí. Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

Một tiến trình Kafka 4.4.0 chạy cả broker và controller KRaft trong WSL2. Ứng dụng kết nối `127.0.0.1:9092`. Cổng `9093` dành cho controller. Cả hai chỉ lắng nghe trên loopback, dùng PLAINTEXT. Một nút có hệ số sao chép 1. Nếu nút dừng, cả đọc lẫn ghi đều bị gián đoạn. Mất đĩa có thể mất dữ liệu.

## Vận hành

Chạy từ thư mục gốc dự án trong PowerShell. Máy GO-MO đã cài đặt chỉ cần hai lệnh sau.

```powershell
wsl -d GO-MO -u gomo -- bash M12/run.sh status
wsl -d GO-MO -u gomo -- bash M12/run.sh smoke
```

Khi dựng lại trên GO-MO sau M00, chạy lần lượt các bước sau.

```powershell
wsl -d GO-MO -u root -- bash M00/kafka/setup.sh
wsl -d GO-MO -u root -- bash M12/setup.sh
```

- Dùng `wsl -d GO-MO -u root -- systemctl stop gomo-kafka` khi cần dừng. Dùng `start` để bật lại. Nếu sửa cấu hình broker, dừng dịch vụ rồi chạy lại `M12/setup.sh`.

- `status` kiểm tra cluster ID, broker, leader, replica, ISR và chính sách topic. Mỗi dòng nhóm in trạng thái và offset tiếp theo theo thứ tự partition 0, 1, 2. `EMPTY` nghĩa là nhóm chưa có worker đang kết nối. `ABSENT` và `None` cho biết nhóm hoặc offset chưa tồn tại hay đã hết hạn. Broker đặt thời gian lưu offset nhóm trống là 7 ngày.

## Chính sách lưu của V1

Mỗi topic có ba partition. [Cấu hình dùng chung](clients.py) đặt `cleanup.policy=delete`, segment 32 MiB hoặc 1 giờ. Thời gian lưu tính theo lúc broker nhận bản ghi (`LogAppendTime`), giúp phát lại CSV cũ. Giữ `event_time` trong payload để tính cửa sổ theo thời gian đo.

| Topic | Thời gian | MiB mỗi partition | Nhóm đọc |
|---|---:|---:|---|
| `gomo.traffic.raw` | 24 giờ | 1.536 | G01, G02 |
| `gomo.traffic.clean` | 24 giờ | 1.536 | G03, G04 |
| `gomo.traffic.15m` | 72 giờ | 512 | G05 |
| `gomo.forecast` | 24 giờ | 768 | G06, G07 |
| `gomo.dlq` | 72 giờ | 128 | Cách ly lỗi của M14, chưa có nhóm đọc riêng |

Các con số trên là ước tính. Partition nhận nhiều dữ liệu hoặc phát lại nhanh có thể chạm ngưỡng byte trước thời hạn. Khi có tải thực, đo byte/giây trên partition lớn nhất, nhân với số giây muốn giữ và cộng phần dự phòng. So sánh với dung lượng trống trên cả ổ D và Linux. Xem [cấu hình topic của Apache Kafka](https://kafka.apache.org/44/configuration/topic-configs/).

[Cấu hình client](clients.py) · [Quản lý topic](admin.py) · [Kiểm tra broker](smoke.py)
