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

[M00](../M00/kafka/setup.sh) chuẩn bị Java 17, Kafka và môi trường Python riêng. [M12](setup.sh) chỉ format thư mục dữ liệu trống, cài [cấu hình](server.properties) và bật [dịch vụ systemd](gomo-kafka.service) chạy dưới tài khoản `gomo`. Khi dùng lâu trên WSL2, giữ một phiên `wsl -d GO-MO -u gomo` mở. Dịch vụ khởi động cùng distro.

- Dữ liệu và metadata nằm tại `/var/lib/gomo/kafka`, cấu hình tại `/etc/gomo/kafka/server.properties`, log tại `/var/log/gomo/kafka`.
- Xem lỗi khởi động bằng `wsl -d GO-MO -u root -- journalctl -u gomo-kafka -n 60 --no-pager`.
- Dùng `wsl -d GO-MO -u root -- systemctl stop gomo-kafka` khi cần dừng. Dùng `start` để bật lại. Nếu sửa cấu hình broker, dừng dịch vụ rồi chạy lại `M12/setup.sh`.
- `bash M12/run.sh provision` tạo topic còn thiếu, kiểm tra cấu hình và khởi tạo offset 0 cho nhóm chưa tồn tại khi cả ba partition chưa từng có dữ liệu. Chạy lại giữ nguyên offset hiện có. Nếu cấu hình topic khác chính sách, lệnh báo lỗi để người vận hành kiểm tra trước khi thay đổi thời hạn lưu hoặc số partition.
- `status` kiểm tra cluster ID, broker, leader, replica, ISR và chính sách topic. Mỗi dòng nhóm in trạng thái và offset tiếp theo theo thứ tự partition 0, 1, 2. `EMPTY` nghĩa là nhóm chưa có worker đang kết nối. `ABSENT` và `None` cho biết nhóm hoặc offset chưa tồn tại hay đã hết hạn. Broker đặt thời gian lưu offset nhóm trống là 7 ngày.

## Dung lượng và thời gian đọc bù

Mỗi topic có ba partition. [Cấu hình dùng chung](clients.py) đặt `cleanup.policy=delete`, segment 32 MiB hoặc 1 giờ. Thời gian lưu tính theo lúc broker nhận bản ghi (`LogAppendTime`), giúp phát lại CSV cũ. Giữ `event_time` trong payload để tính cửa sổ theo thời gian đo.

| Topic | Thời gian | MiB mỗi partition | Nhóm đọc |
|---|---:|---:|---|
| `gomo.traffic.raw` | 24 giờ | 1.536 | G01, G02 |
| `gomo.traffic.clean` | 24 giờ | 1.536 | G03, G04 |
| `gomo.traffic.15m` | 72 giờ | 512 | G05 |
| `gomo.forecast` | 24 giờ | 768 | G06, G07 |
| `gomo.dlq` | 72 giờ | 128 | Cách ly lỗi của M14, chưa có nhóm đọc riêng |

Ổ D chứa đĩa ảo WSL còn khoảng 53 GiB lúc triển khai. Tổng ngưỡng dữ liệu là 13,125 GiB. Cần dành thêm chỗ cho segment đang ghi, chỉ mục, log, dữ liệu nội bộ Kafka và Hadoop. Kafka dọn theo segment, vì vậy tổng ngưỡng này không phải hạn mức đĩa cứng.

Giả định ban đầu là chịu gián đoạn 12 giờ và còn 12 giờ để đọc bù ở tốc độ nguồn bình thường. Với 4.439 cảm biến mỗi phút, giả sử 512 byte mỗi sự kiện bao gồm chi phí lưu, một ngày chiếm khoảng 3,05 GiB mỗi topic Raw hoặc Clean. Mỗi topic này được cấp 4,5 GiB. Dữ liệu 15 phút giữ mục tiêu ba ngày để dựng lại W3 dài 12 mốc và đối chiếu lịch sử. Với 1 KiB mỗi sự kiện, ba ngày chiếm khoảng 1,22 GiB trên ngưỡng 1,5 GiB. Forecast dự trù khoảng 1,22 GiB/ngày nếu mỗi lượt có 53.268 dòng, 96 lượt/ngày và trung bình 256 byte/dòng.

Các con số trên là ước tính. Partition nhận nhiều dữ liệu hoặc phát lại nhanh có thể chạm ngưỡng byte trước thời hạn. Khi có tải thực, đo byte/giây trên partition lớn nhất, nhân với số giây muốn giữ và cộng phần dự phòng. So sánh với dung lượng trống trên cả ổ D và Linux. Xem [cấu hình topic của Apache Kafka](https://kafka.apache.org/44/configuration/topic-configs/).

## Giao diện cho M13–M16

Dùng `/opt/gomo/kafka-python/bin/python` từ gốc dự án. [Bảng định tuyến G01–G07](../PHAN_RA_KIEN_TRUC_GO_MO_V1.md#consumer-groups) tương ứng với `M12.clients.GROUPS`. M12 cung cấp cấu hình và hàm tạo client. [M16](../M16/README.md) đã triển khai G01, G06 và G07. [M14](../M14/README.md) chạy G02–G04. [M15](../M15/README.md) chạy G05.

- `producer()` bật idempotence và `acks=all`. Khi gửi số đo, dùng cùng khóa `str(sensor_id).encode("utf-8")` để giữ thứ tự theo cảm biến trên mỗi topic. Xử lý lỗi delivery và chờ xác nhận trước khi commit đầu vào.
- `consumer("G03")` đăng ký đúng topic và `group.id` của G03. Mặc định chạy một consumer mỗi nhóm. Bắt đầu từ offset đã lưu hoặc bản ghi sớm nhất còn lại. Client tắt tự động lưu và commit offset. Sau khi đã ghi bền vững kết quả và trạng thái, gọi `client.commit(message=msg, asynchronous=False)` cho phần liên tục đã xử lý, kiểm tra lỗi từng partition. Khi ghi ngoài Kafka, chống cộng trùng bằng khóa và giao dịch.
- Trước khi tăng worker, lưu trạng thái cửa sổ cùng vị trí đọc theo partition. Dùng callback `on_revoke` để chốt phần đã lưu, `on_assign` để khôi phục trước khi xử lý, `on_lost` để bỏ trạng thái cục bộ khi mất quyền sở hữu. G05 cần đủ ba partition để ghép W3 toàn mạng, giữ một consumer cho tới khi có cơ chế đồng bộ toàn mạng.

## Kết quả kiểm thử trên WSL2 ngày 12/12/2026

[Phép thử](smoke.py) tạo bốn topic và bảy nhóm có tiền tố ngẫu nhiên, sau đó dọn các tài nguyên thử. Hai lượt gửi mỗi lượt một bản ghi trên từng partition của bốn topic. Lượt đầu cả bảy nhóm cùng đạt offset 1 trên cả ba partition. Lượt sau G01 và G07 dừng, G05 đọc nhưng chưa commit. G02, G03, G04 và G06 đạt offset 2. Khi mở lại G01, G05 và G07, cả bảy nhóm đều đạt offset 2. Thêm một worker G02 cho kết quả chia partition `[0, 1]` và `[2]`.

Sau khi khởi động lại dịch vụ và chạy lại setup, checksum của `meta.properties` giữ nguyên và cả 21 offset thật vẫn bằng 0. Có thể xem log thử (`tests/runtime/m12/smoke.log`), trạng thái (`tests/runtime/m12/status.log`) và quorum (`tests/runtime/m12/quorum.log`) trên máy triển khai. Các log cục bộ nằm ngoài Git.

Phép thử phát dữ liệu mẫu độc lập vào từng topic. Việc làm sạch, chuyển trạng thái cửa sổ giữa worker, suy luận, công bố lên SQLite, HDFS và Hive thuộc các bước triển khai tiếp theo.
