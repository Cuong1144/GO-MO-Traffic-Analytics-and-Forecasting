# M04 · Vùng dữ liệu thô GO-MO

[raw_storage.py](raw_storage.py) quản lý phân vùng Traffic từ [Flume](../M02/README.md) và snapshot Sensors từ [Sqoop](../M03/README.md). [Hive](schema.hql) đọc dữ liệu tại chỗ để M05 làm sạch.

## Bố cục HDFS

```text
/gomo/
├── raw/
│   ├── .staging/
│   ├── traffic/year=YYYY/month=MM/day=DD/hour=HH/
│   └── sensors/snapshot_id=<mã_lần_nhập>/
├── clean/
└── results/
```

Traffic dùng giờ trong `entry_date` theo Europe/Madrid. Các khóa phân vùng là chuỗi cố định `YYYY`, `MM`, `DD`, `HH` để khớp đường dẫn và hỗ trợ lọc trực tiếp trong Hive. Timestamp gốc được giữ nguyên. Các bản ghi có cùng giờ địa phương nằm chung phân vùng. CSV không có thông tin độ lệch UTC để tách hai lần xuất hiện của một giờ khi đổi giờ mùa hè.

Sensors là danh mục theo từng lần nhập. M03 ghi toàn bộ danh mục vào một `snapshot_id` mới. Khi kết hợp dữ liệu, M05 chỉ định phiên bản Sensors đã xác minh để mỗi ID chỉ xuất hiện một lần trong phép nối.

## Quy ước ghi và theo dõi tệp

- Dùng CSV UTF-8 không có dòng tiêu đề trong vùng Raw. Dấu phẩy phân cách trường. Trường có dấu phẩy được bao bằng dấu nháy kép. Mỗi bản ghi phải nằm trên một dòng. Nguồn có ký tự gạch chéo ngược cần được thoát theo OpenCSV trước khi xuất. Ô trống và các mã như `010` được giữ ở dạng chuỗi.
- Ghi lô chưa hoàn tất dưới `/gomo/raw/.staging` hoặc một vị trí ngoài đường dẫn Hive. Chuyển tệp bằng rename HDFS vào phân vùng sau khi đóng tệp. M02 và M03 dùng tên ổn định theo lô để có thể kiểm tra khi chạy lại. Phân vùng được đăng ký sau khi tệp đã xuất hiện.
- Với Traffic, gom các đợt phát theo giờ vào ít tệp hoàn chỉnh nhất có thể. Mốc theo dõi là 128 MiB mỗi tệp. Một phân vùng giờ có dung lượng nhỏ hơn mốc này vẫn giữ một tệp. Sensors có dung lượng nhỏ và ưu tiên một tệp CSV mỗi lần nhập. Script `inventory` liệt kê số tệp, tổng byte, tệp lớn nhất và số tệp dưới 128 MiB theo phân vùng. Cảnh báo có ý nghĩa khi một phân vùng có nhiều tệp nhỏ, đặc biệt sau các lần chạy lại.
- Các bảng External `gomo_raw.traffic` và `gomo_raw.sensors` đọc từ HDFS qua OpenCSVSerde. Kiểu số và thời gian được chuyển đổi khi xử lý M05. Kiểu chuỗi ở vùng Raw giúp giữ cờ nội suy và các trường có dạng `7.0` từ CSV gốc. [Tài liệu OpenCSVSerde của Apache Hive](https://hive.apache.org/docs/latest/user/csv-serde/).

## Vận hành trên GO-MO

Chạy từ PowerShell ở thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M04/run.sh init
wsl -d GO-MO -u gomo -- bash M04/run.sh register
wsl -d GO-MO -u gomo -- bash M04/run.sh inventory
```

Đối chiếu số dòng theo giờ và `snapshot_id` trước khi giao cho [M05](../M05/README.md).
