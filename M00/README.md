# M00 · Hạ tầng GO-MO

> Khởi động V2 bằng `python gomo.py` theo [hướng dẫn V2](../V2_CA_NHAN.md). Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

Cụm một nút chạy trên distro WSL2 riêng `GO-MO` (Ubuntu 22.04.5 LTS). Đĩa Linux nằm trong `M00/runtime/wsl` trên ổ D. Các daemon GO-MO chạy dưới tài khoản Linux `gomo`. Hadoop, YARN, Hive và Oozie được quản lý bằng systemd. Flume chạy dưới dạng agent khi nhận tệp. Sqoop và Pig chạy theo lệnh.

| Thành phần | Phiên bản | Điểm truy cập hoặc vai trò |
|---|---|---|
| OpenJDK | 8u514 | Java cho cụm Hadoop |
| Kafka KRaft | 4.4.0 | OpenJDK 17, broker nội bộ `127.0.0.1:9092`, controller `127.0.0.1:9093` |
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

## Điều hành cả cụm GO-MO từ PowerShell

Chạy tại gốc dự án trên máy đã cài M00 và M12. [stack.ps1](stack.ps1) gọi [bộ điều hành](stack.py) trong WSL và giữ một phiên nền khi chạy `start`. Các worker chạy bằng tài khoản `gomo`. Lệnh điều hành dùng root để quản lý systemd trên distro GO-MO.

```powershell
.\M00\stack.ps1 start
$s = .\M00\stack.ps1 status | ConvertFrom-Json
$s.ready
$s.groups
$s.issues
$s.partitions | Format-Table branch, partition, committed, local_next, end, lag
```

`start` bật MySQL, HDFS, YARN, HistoryServer, Hive, Oozie và Kafka, kiểm tra cấu hình M12, rồi mở G01–G07, M11 và M17. Gọi lại để bổ sung dịch vụ thiếu. Tên unit cố định và khóa điều hành ngăn chạy trùng. Các unit ứng dụng chỉ tồn tại trong phiên WSL. Sau khi tắt WSL hoặc khởi động lại máy, chạy lại `start`. Nếu đang trong Linux, dùng `bash M00/stack.sh start` với root và giữ phiên WSL mở.

Mở [dashboard M11](http://127.0.0.1:8767/) hoặc [API](http://127.0.0.1:8767/api/status). G03, G05, G06 và M11 dùng chung `/var/lib/gomo/m16/dashboard.sqlite`. M17 đọc [năm DB mặc định](../M17/README.md) mỗi 5 giây. M11 phục vụ SQLite ở chế độ `--read-only`. G01 lưu mọi nguồn vào HDFS và chỉ chuyển giờ đủ dữ liệu của luồng trong [g01.json](g01.json) qua Flume. Xem [cách chọn nguồn và kết quả nghiệm thu](../M16/README.md).

Phát dữ liệu bằng `publish` sau khi khởi động. Lệnh kiểm tra lại dịch vụ, HDFS, YARN, Oozie, cổng Hive, một consumer đúng PID giữ ba partition cho từng nhóm, API M11 và mẫu M17 còn hạn. Nếu chưa sẵn sàng, lệnh trả mã khác 0 trước khi gọi M13. Dùng tên luồng mới cho từng lần thử độc lập. Lệnh M13 riêng lẻ không đi qua phép kiểm tra này.

```powershell
.\M00\stack.ps1 publish simulate --stream demo02 --start 2022-01-03T10:00 --minutes 32 --sensors 12
```

Kết thúc producer trước khi dừng. Để chốt số liệu trước khi tắt, kiểm tra `lag` về 0 và không còn workflow Oozie đang xử lý. `ready` báo khả năng nhận dữ liệu, vẫn có thể có bản tin đang xử lý. `stop` dừng cả hạ tầng dùng chung trong GO-MO, gồm MySQL và Oozie. Worker hoàn tất lô đang xử lý rồi đóng consumer. Cửa sổ mở, DB và offset được giữ lại. Xem nhật ký từng unit bằng lệnh thứ hai.

```powershell
.\M00\stack.ps1 stop
wsl -d GO-MO -u root -- journalctl -u gomo-stack-g05 -n 50 --no-pager
```

### Nghiệm thu ngày 13/12/2026

Kết quả kiểm tra (`tests/runtime/stack_20261213/verified.json`) trên cụm thật, dùng các topic và nhóm mặc định. Khởi động (`tests/runtime/stack_20261213/start.json`) và khởi động lần hai (`tests/runtime/stack_20261213/repeat.json`) giữ nguyên PID. Dừng (`tests/runtime/stack_20261213/stop.json`) đưa 19 dịch vụ về inactive và chặn phát (`tests/runtime/stack_20261213/blocked.json`). Sau khởi động lại (`tests/runtime/stack_20261213/restart.json`), [bộ kiểm tra](../tests/check_stack.py) đối chiếu inode và SHA-256 nội dung từng bảng trong 5 DB, 37 cửa sổ M17 cùng 21 vị trí Kafka trước (`tests/runtime/stack_20261213/state-before.json`) và sau (`tests/runtime/stack_20261213/state-after.json`).

Luồng mô phỏng `sim_stack13a` có 12 cảm biến, phát 32 phút rồi thêm 15 phút sau khi khởi động lại. M11 và M17 (`tests/runtime/stack_20261213/continued-state.json`) ghi nhận 46 phút đã chốt, phút cuối còn mở. G01 lưu 564 bản, G05 nhận 36 bản tổng hợp. Trạng thái cuối (`tests/runtime/stack_20261213/final.json`) có 7 nhóm STABLE và lag bằng 0. W3 còn chờ, G06/G07 chưa nhận dự báo trong phép thử này. Giữ nguyên ngưỡng vận hành.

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

## Môi trường Kafka cho M12

Trên GO-MO Ubuntu 22.04 x86_64 đã có `gomo`, chạy hai lệnh từ gốc dự án. Bước này độc lập với bộ kiểm thử Hadoop.

```powershell
wsl -d GO-MO -u root -- bash M00/kafka/setup.sh
wsl -d GO-MO -u root -- bash M12/setup.sh
```

[M00](kafka/setup.sh) cài OpenJDK 17, kiểm tra SHA-512 gói Apache Kafka và cài thư viện Python 3.10 theo [tệp khóa](kafka/requirements.lock) vào `/opt/gomo/kafka-python`. Có thể đặt trước `kafka_2.13-4.4.0.tgz` tại `M00/runtime/kafka/`. Ubuntu có thể chuyển `/usr/bin/java` sang Java 17. Dùng `source M00/env.sh` để chạy Hadoop với Java 8. Dịch vụ Kafka tự đặt `JAVA_HOME` riêng. [M12](../M12/README.md) quản lý KRaft, topic, consumer group và kiểm thử.

## Cấu hình và vị trí lưu

- `/etc/gomo` chứa cấu hình Hadoop, Tez, Hive và Oozie.
- `/var/lib/gomo` chứa dữ liệu HDFS, trạng thái Oozie và thông tin kết nối MySQL. Mật khẩu được tạo trong Linux và chỉ cấp quyền đọc cho tài khoản dịch vụ cần dùng.
- `/opt/gomo` chứa các bản Apache và JDBC driver.
- Thứ tự dựng lại GO-MO trên Ubuntu 22.04 có systemd là [bootstrap.sh](bootstrap.sh), [fetch.sh](fetch.sh) cho `hadoop hive tez flume sqoop pig`, [hadoop_setup.py](hadoop_setup.py), [hive_setup.py](hive_setup.py), [oozie_setup.py](oozie_setup.py), [setup.sh cho PyTorch](recovery/setup.sh), rồi [verify.sh](verify.sh). Chạy các bước cài đặt bằng root. Gói Oozie và thư viện dùng chung của phép thử được chuẩn bị bởi `oozie_setup.py`.
