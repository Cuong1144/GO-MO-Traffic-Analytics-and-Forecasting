# M04 · Vùng dữ liệu thô GO-MO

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

`init` tạo các thư mục HDFS và hai bảng. `register` đăng ký các phân vùng có tệp đã hoàn tất theo đường dẫn hợp lệ. `inventory` đọc metadata HDFS. Nếu M02 nạp lại hai giờ thử nghiệm bằng Flume, đối chiếu nội dung và xử lý tệp thử trước khi công bố lô để tránh đếm trùng.

```sql
SELECT t.sensor_id, t.entry_date, t.is_interpolated, s.name
FROM gomo_raw.traffic t
JOIN gomo_raw.sensors s
  ON t.sensor_id = s.id AND s.snapshot_id = 'go_mo_source_m04'
WHERE t.`year` = '2022' AND t.`month` = '01'
  AND t.`day` = '01' AND t.`hour` = '00'
LIMIT 10;
```

## Phép thử với dữ liệu thật

`pilot` lấy đầy đủ bản ghi trong hai giờ `00` và `01` ngày 01/01/2022 từ Traffic 2022, cùng toàn bộ `traffic_sensors.csv`. Đây là dữ liệu kiểm chứng được nạp trực tiếp từ CSV. Đường nạp Flume và Sqoop ở quy mô dự án thuộc M02–M03. Khi chạy lại, tệp đã có được so sánh theo nội dung. Hive kiểm tra số dòng từng giờ, giờ ghi nhận so với đường dẫn, cờ `010`, số ID Sensors duy nhất, tên chứa dấu phẩy và số dòng khớp khóa.

```powershell
wsl -d GO-MO -u gomo -- bash M04/run.sh pilot
```

Lệnh trên đọc hết tệp Traffic 2022. Để giảm thời gian đọc qua ổ đĩa gắn vào WSL, có thể lọc đủ hai giờ bằng ripgrep trên Windows rồi truyền tệp không tiêu đề qua tham số `--traffic-extract`.

| Phân vùng | Số tệp | Byte | Số dòng Hive |
|---|---:|---:|---:|
| Traffic 2022-01-01 00 | 1 | 665.625 | 17.672 |
| Traffic 2022-01-01 01 | 1 | 674.351 | 17.672 |
| Sensors `go_mo_source_m04` | 1 | 903.147 | 5.258 |

Khớp khóa đủ 35.344 dòng Traffic. Không có dòng nào nằm sai giờ. Hive giữ 131 cờ `010` và đọc đúng 313 tên có dấu phẩy. `EXPLAIN DEPENDENCY` của truy vấn lọc giờ `00` liệt kê đúng một phân vùng đầu vào. [Nhật ký kết quả](pilot-result.log).
