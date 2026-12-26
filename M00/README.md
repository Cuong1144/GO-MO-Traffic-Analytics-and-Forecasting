# M00 · Vận hành cụm V1

[stack.ps1](stack.ps1) gọi [stack.py](stack.py) để quản lý dịch vụ trong WSL2 `GO-MO`. Với V2, dùng [gomo.py](../V2_CA_NHAN.md).

## Cấu hình đã kiểm thử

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

## Kiểm tra cụm

Từ PowerShell tại gốc dự án sau khi cài M00 và [M12](../M12/README.md), kiểm tra `ready`, lỗi dịch vụ và độ trễ từng phân vùng.

```powershell
.\M00\stack.ps1 start
$s = .\M00\stack.ps1 status | ConvertFrom-Json
$s.ready
$s.groups
$s.issues
$s.partitions | Format-Table branch, partition, committed, local_next, end, lag
```

Mở [dashboard M11](http://127.0.0.1:8767/) hoặc [API](http://127.0.0.1:8767/api/status). G03, G05, G06 và M11 dùng chung `/var/lib/gomo/m16/dashboard.sqlite`. M17 đọc [năm DB mặc định](../M17/README.md) mỗi 5 giây. M11 phục vụ SQLite ở chế độ `--read-only`. G01 lưu mọi nguồn vào HDFS và chỉ chuyển giờ đủ dữ liệu của luồng trong [g01.json](g01.json) qua Flume. Xem [cách chọn nguồn và kết quả nghiệm thu](../M16/README.md).

Kết thúc producer trước khi dừng. Để chốt số liệu trước khi tắt, kiểm tra `lag` về 0 và không còn workflow Oozie đang xử lý. `ready` báo khả năng nhận dữ liệu, vẫn có thể có bản tin đang xử lý. `stop` dừng cả hạ tầng dùng chung trong GO-MO, gồm MySQL và Oozie. Worker hoàn tất lô đang xử lý rồi đóng consumer. Cửa sổ mở, DB và offset được giữ lại. Xem nhật ký từng unit bằng lệnh thứ hai.

```powershell
.\M00\stack.ps1 stop
wsl -d GO-MO -u root -- journalctl -u gomo-stack-g05 -n 50 --no-pager
```

## Xác minh hạ tầng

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

Xem [thiết lập Hadoop](hadoop_setup.py), [Hive](hive_setup.py) và [Oozie](oozie_setup.py). Chỉ dùng các bước khởi tạo trên môi trường đã chuẩn bị phù hợp.
