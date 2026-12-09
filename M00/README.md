# M00 · Hạ tầng GO-MO

Cụm một nút chạy trên distro WSL2 riêng `GO-MO` (Ubuntu 22.04.5 LTS). Đĩa Linux nằm trong `M00/runtime/wsl` trên ổ D. Các daemon GO-MO chạy dưới tài khoản Linux `gomo`. Hadoop, YARN, Hive và Oozie được quản lý bằng systemd. Flume chạy dưới dạng agent khi nhận tệp. Sqoop và Pig chạy theo lệnh.

| Thành phần | Phiên bản | Điểm truy cập hoặc vai trò |
|---|---|---|
| OpenJDK | 8u514 | Java cho các thành phần Apache |
| Hadoop | 3.3.6 | HDFS `hdfs://127.0.0.1:19000`, [NameNode](http://127.0.0.1:19870/), [YARN](http://127.0.0.1:18088/) |
| MySQL | 8.0.46 | `127.0.0.1:13306`, schema `gomo_metastore` và `gomo_sensors` |
| Hive | 3.1.3 | JDBC `jdbc:hive2://127.0.0.1:10000/default`, Metastore `thrift://127.0.0.1:19083` |
| Tez | 0.10.2 | Thư viện trên HDFS tại `/gomo/lib/tez-runtime.tar.gz` |
| Flume | 1.11.0 | SpoolDir → HDFS |
| Sqoop | 1.4.7 | MySQL → HDFS qua Connector/J 8.4.0 |
| Pig | 0.18.0 | Chạy Pig Latin trên Tez và YARN |
| Oozie | 5.2.1 | `http://127.0.0.1:11000/oozie` trong `GO-MO`, cơ sở dữ liệu điều phối Derby |
| Python, PyTorch và NumPy | 3.10.12, 2.11.0+cpu và 2.2.6 | Môi trường cho Oozie Shell Action chạy Graph WaveNet |

Cổng MySQL `13306` tránh xung đột với distro Ubuntu cũ. Pig dùng cùng phiên bản Tez và Protobuf với thư viện chạy trên YARN. Oozie dùng gói nhị phân openEuler đã kiểm tra chữ ký RPM và thư viện Hadoop 3.3.6 của cụm. HDFS lưu một bản sao, phù hợp với một DataNode.

## Mở cụm và chạy kiểm thử

Mở một cửa sổ PowerShell và giữ phiên Linux trong khi sử dụng giao diện web.

```powershell
wsl -d GO-MO -u gomo --cd /var/lib/gomo
```

Chạy bộ kiểm thử từ PowerShell. Script tạo dữ liệu mẫu riêng trên HDFS dưới `/gomo/m00` và dùng bảng `gomo_sensors.m00_probe` cho Sqoop. Nhật ký từng bài nằm trong thư mục `/var/log/gomo/verify.*` mà script in ra.

```powershell
wsl -d GO-MO -u root -- bash /mnt/d/ML/BTLBigdata/M00/verify.sh
```

| Bài thử | Tiêu chí đạt |
|---|---|
| HDFS và YARN | Đọc lại đúng tệp mẫu và WordCount trả về `gomo = 2` |
| MySQL | Kết nối thành công và đọc được phiên bản schema Metastore |
| Flume | Agent lấy tệp từ SpoolDir và đọc lại được `1001,42` từ HDFS |
| Sqoop | Import hai dòng từ MySQL qua MapReduce và đối chiếu đúng nội dung trên HDFS |
| Hive và Pig | Hai job chạy trên Tez, cùng trả về tổng `30` cho ID `1001` |
| Oozie | Workflow kết thúc `SUCCEEDED` và tạo được thư mục trên HDFS |
| Oozie Shell và PyTorch | Launcher YARN của `gomo` đọc checkpoint từ HDFS, chạy tensor và ghi kết quả vào staging |

Kiểm thử M00 dùng dữ liệu nhỏ. Lịch Coordinator và cấu hình các action nghiệp vụ thuộc M07.

## M00.11 · Môi trường khôi phục trong Oozie

Cài môi trường Python 3.10 trên nút Ubuntu 22.04 x86_64 của GO-MO. Script cài các wheel CPU theo phiên bản và SHA-256 đã khóa, chạy `pip check` và xác minh PyTorch chuyển được tensor CPU sang NumPy khi chạy dưới tài khoản `gomo`. Mỗi khóa có một đường dẫn runtime riêng dưới `/opt/gomo/recovery`. Khi nộp workflow, phép thử truyền đường dẫn runtime cụ thể để launcher dùng đúng phiên bản ngay cả khi liên kết `current` được cập nhật. [Script cài đặt](recovery/setup.sh) · [Khóa phụ thuộc](recovery/requirements-cpu.lock).

```powershell
wsl -d GO-MO -u root -- bash /mnt/d/ML/BTLBigdata/M00/recovery/setup.sh
wsl -d GO-MO -u gomo -- bash /mnt/d/ML/BTLBigdata/M00/smoke-recovery.sh
```

Có thể truyền thư mục wheel vào `setup.sh` để cài ngoại tuyến. Tệp khóa yêu cầu đúng wheel CPython 3.10 cho Linux x86_64.

Phép thử dùng Graph WaveNet hiện có với checkpoint trọng số khởi tạo và một tensor có các ô bị che chủ động. Trong container, action xác minh tài khoản, tải checkpoint từ HDFS, đối chiếu SHA-256 và nạp trọng số bằng `weights_only=True`. Action kiểm tra đầu ra hữu hạn và giữ đúng kích thước `[4, 2, 100, 16]`, rồi ghi `probe.json` với quyền của `gomo` vào `/gomo/m00/recovery/<lượt>/staging`. Chương trình nộp đọc lại tệp và đối chiếu với nội dung trong log của launcher. [Workflow](recovery/workflow.xml) · [Mã chạy trong action](recovery/action.sh).

## M00.12 · Đo và cấu hình launcher

Lô thử có 4 cửa sổ, 2 chỉ số, 100 cảm biến và 16 mốc, chạy với một luồng PyTorch trên CPU. Lượt đo cấp 1.536 MiB và 1 vCore, ghi nhận RSS đỉnh tiến trình Python khoảng 259 MiB, tổng RSS đỉnh cây tiến trình launcher khoảng 527 MiB và thời gian action khoảng 8,9 giây, gồm đọc checkpoint và ghi HDFS. Riêng forward mất khoảng 0,15 giây. RSS của cây tiến trình được lấy mẫu khoảng mỗi 100 ms và cộng các giá trị RSS tại cùng thời điểm. [Nhật ký đo](runtime/recovery_20261208/calibration.log).

Cấu hình mặc định là **1.024 MiB, 1 vCore, heap JVM 256 MiB, một lần thử launcher và 30 giây cho lệnh Shell**. Giới hạn 30 giây bắt đầu khi launcher thực thi lệnh, gồm tải checkpoint, suy luận và ghi tệp. GNU `timeout` gửi tín hiệu kết thúc khi hết hạn và cho thêm 5 giây trước khi cưỡng bức dừng. Script nộp job chờ Oozie tối đa 300 giây, gồm thời gian xếp hàng YARN. Các số đo áp dụng cho lô thử này trên cụm một nút. [Cấu hình launcher trong workflow](recovery/workflow.xml) · [Giá trị mặc định của phép thử](recovery/smoke.py).

```powershell
wsl -d GO-MO -u gomo -- bash /mnt/d/ML/BTLBigdata/M00/smoke-recovery.sh --timeout-seconds 1 --expect-timeout
```

Ca ép hết hạn ghi nhận mã 124 của lệnh Shell trong log YARN, workflow ở trạng thái `KILLED` và thư mục staging rỗng. [Nhật ký ca hết hạn](runtime/recovery_20261208/timeout.log).

Ngày 08/12/2026, tất cả phép thử trong `verify.sh` đều đạt. YARN cấp thực tế 1.024 MiB và 1 vCore cho launcher của workflow `0000007-261208140524107-oozie-gomo-W`. RSS đỉnh lấy mẫu của cây tiến trình là 533 MiB, thời gian đo trong action là 9,05 giây và riêng forward mất 0,14 giây. Shell Action kết thúc `OK`, workflow `SUCCEEDED` và tệp trong staging khớp log launcher. [Nhật ký nghiệm thu M00](runtime/recovery_20261208/verification.log).

## Cấu hình và vị trí lưu

- `/etc/gomo` chứa cấu hình Hadoop, Tez, Hive và Oozie.
- `/var/lib/gomo` chứa dữ liệu HDFS, trạng thái Oozie và thông tin kết nối MySQL. Mật khẩu được tạo trong Linux và chỉ cấp quyền đọc cho tài khoản dịch vụ cần dùng.
- `/opt/gomo` chứa các bản Apache và JDBC driver.
- Thứ tự dựng lại GO-MO trên Ubuntu 22.04 có systemd là [bootstrap.sh](bootstrap.sh), [fetch.sh](fetch.sh) cho `hadoop hive tez flume sqoop pig`, [hadoop_setup.py](hadoop_setup.py), [hive_setup.py](hive_setup.py), [oozie_setup.py](oozie_setup.py), [setup.sh cho PyTorch](recovery/setup.sh), rồi [verify.sh](verify.sh). Chạy các bước cài đặt bằng root. Gói Oozie và thư viện dùng chung của phép thử được chuẩn bị bởi `oozie_setup.py`.
