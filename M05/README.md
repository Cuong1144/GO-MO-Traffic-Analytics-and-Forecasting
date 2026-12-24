# M05 · Làm sạch và kết hợp dữ liệu GO-MO

> Batch V2 ghép các khoảng W2 với danh mục M03 rồi ghi Clean dạng ORC. Phân biệt với topic clean theo phút. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Hive chạy trên Tez, đọc các phân vùng đã đăng ký trong `gomo_raw.traffic` và một snapshot chỉ định của `gomo_raw.sensors`. Kết quả dùng chung cho Hive và Pig được lưu theo năm, tháng, ngày và giờ.

| Bảng Hive | Đường dẫn HDFS | Nội dung |
|---|---|---|
| `gomo_clean.traffic_enriched` | `/gomo/clean/traffic_enriched/year=YYYY/month=MM/day=DD/hour=HH` | Một dòng cho mỗi khóa Traffic hợp lệ, gồm số đo, cờ chất lượng, thông tin cảm biến và ID snapshot |
| `gomo_clean.traffic_quality` | `/gomo/clean/traffic_quality/year=YYYY/month=MM/day=DD/hour=HH` | Một dòng thống kê theo giờ, gồm số dòng đọc, khóa lỗi, dòng trùng, dòng sạch, kết quả khớp và số ô đo thiếu hoặc lỗi |

Cả hai bảng là External Table lưu ORC nén Snappy. Trình chạy đối chiếu số dòng và khóa duy nhất khi đọc lại bằng Hive, đồng thời kiểm tra codec và số dòng trong metadata của từng tệp ORC. [Tài liệu ORC của Apache Hive](https://hive.apache.org/docs/latest/language/languagemanual-orc/).

## Phiên bản Clean và Verify Clean

M05 ghi `clean_run_id` trong dòng chất lượng của từng giờ. Bảng nội bộ `traffic_quality_versioned` đọc mã này từ cùng các tệp ORC mà bảng công khai `traffic_quality` sử dụng. Verify Clean đối chiếu vị trí phân vùng Hive, snapshot trên từng dòng, mã lượt ghi, số dòng, khóa duy nhất, số dòng khớp và số ID thiếu cảm biến. M05 đọc từng tệp ORC qua HDFS để tính SHA-256 và xác minh các tệp giữ nguyên trong lúc kiểm tra.

Khi các kiểm tra đạt, M05 trả manifest có mã lượt chạy, snapshot, phiên bản metadata Sensors, giờ đã xác minh, số liệu chất lượng và đường dẫn, kích thước, SHA-256 của từng tệp. `clean_version` là SHA-256 của phần nội dung manifest. Action `verify-clean` ghi `_CLEAN_READY` trong thư mục lượt chạy M07 rồi mới cho Oozie vào Decision `clean-verified`. Thiếu phân vùng, sai phiên bản hoặc ORC lỗi sẽ đưa workflow vào nhánh lỗi. [Workflow M07](../M07/workflow.xml).

## Quy tắc xử lý

- ID là số nguyên không âm trong phạm vi INT và chấp nhận số 0, số 0 đầu hoặc phần thập phân toàn 0. Traffic phải có ngày giờ hợp lệ, đúng phân vùng và đúng mốc 15 phút. Dòng có khóa sai bị loại và đếm riêng. Giờ ghi nhận vẫn theo giờ địa phương Madrid như ở M04.
- Ô đo trống, sai kiểu, tràn INT hoặc ngoài miền hợp lệ được chuyển thành NULL. Lưu lượng và tốc độ nhận số nguyên không âm, độ chiếm dụng nhận 0–100. Giữ giá trị 0 và các cực trị hợp lệ theo kiểu dữ liệu. Cờ lỗi chuẩn hóa thành `N`, `E`, `S` hoặc NULL. Cờ nội suy giữ kiểu chuỗi, gồm `0` hoặc ba chữ số nhị phân, ví dụ `010`. Cột `invalid_flag_rows` đếm dòng raw có ít nhất một cờ không rỗng nhưng sai định dạng. Hai bộ đếm ô đo cũng tính trên dữ liệu raw.
- Với Traffic trùng khóa, ưu tiên theo thứ tự cờ lỗi `N`, NULL, `E`, `S`, sau đó ưu tiên nhiều số đo hợp lệ và ít chỉ số nội suy. Nếu còn hòa, sắp theo cờ nội suy rồi các giá trị số đo để chọn nhất quán.
- Sensors cắt khoảng trắng ở hai đầu, chuẩn hóa nhóm điểm đo, giữ mã nội bộ dạng chuỗi và kiểm tra kiểu, phạm vi của các trường số. Nếu một ID chuẩn hóa xuất hiện nhiều lần, lấy bản ghi có ít nhóm thông tin thiếu nhất rồi sắp theo các trường chuẩn hóa để chọn nhất quán. Snapshot rỗng hoặc không có khóa dùng được làm lệnh dừng.
- Dùng LEFT JOIN để giữ dòng Traffic hợp lệ khi thiếu cảm biến. Các dòng này có `sensor_matched=false` và thông tin cảm biến NULL. Bảng chất lượng đếm số dòng và số ID khác nhau không khớp theo giờ. Chọn MapJoin nếu snapshot Raw tối đa 4 MiB và 50.000 dòng, đồng thời kiểm tra Hive thực sự chọn `Map Join Operator`. Với snapshot vượt giới hạn hoặc khi bật `--no-mapjoin`, Hive dùng shuffle join. [Tài liệu tối ưu kết hợp của Apache Hive](https://hive.apache.org/docs/latest/language/languagemanual-joinoptimization/).

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc. Các phân vùng Raw phải được nạp và đăng ký trước khi chạy. Mỗi lệnh xử lý một ngày và danh sách giờ cụ thể.

```powershell
wsl -d GO-MO -u gomo -- bash M05/run.sh --date 2022-01-01 --hours 00 01 02 03 --snapshot sqoop_daa556f2647ede7977bd2b0c
```

Chạy lại bằng cùng tham số ghi đè các phân vùng giờ đã chọn ở cả hai bảng. Các giờ khác giữ kết quả hiện có. Trình chạy khóa theo ngày trên máy GO-MO. Nếu công bố một đợt bị gián đoạn, chạy lại cùng tham số để hoàn thành cả hai bảng.

```sql
SELECT `hour`, raw_rows, clean_rows, matched_rows, unmatched_rows
FROM gomo_clean.traffic_quality
WHERE `year`='2022' AND `month`='01' AND `day`='01'
ORDER BY `hour`;
```

Pig đọc trực tiếp các phân vùng HDFS bằng `OrcStorage`. Các khóa phân vùng nằm trên đường dẫn, còn `entry_date` nằm trong tệp ORC. [Tài liệu OrcStorage của Apache Pig](https://pig.apache.org/docs/latest/func.html#orcstorage).

```powershell
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; pig -x tez -param input=/gomo/clean/traffic_enriched/year=2022/month=01/day=01/hour=0[0-3] M05/check_pig.pig'
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; python3 -B M05/test_m05.py'
```

Bài kiểm thử thứ hai tạo dữ liệu lỗi cô lập dưới `/gomo/m05_checks`. Nó kiểm tra khóa sai, dòng trùng, giá trị thiếu và sai miền, ID 0, cờ `010`, tên chứa dấu phẩy, khóa không khớp, phân vùng không còn dòng hợp lệ và chạy lại một giờ bằng shuffle join. Sau đó nó xác nhận Verify Clean từ chối sai mã lượt ghi, thiếu phân vùng và tệp ORC hỏng.

## Kết quả trên dữ liệu đã nạp

| Giờ ngày 01/01/2022 | Raw | Clean | Khớp Sensors | Không khớp |
|---|---:|---:|---:|---:|
| 00 | 17.672 | 17.672 | 17.672 | 0 |
| 01 | 17.672 | 17.672 | 17.672 | 0 |
| 02 | 17.672 | 17.672 | 17.672 | 0 |
| 03 | 17.672 | 17.672 | 17.672 | 0 |
| **Tổng** | **70.688** | **70.688** | **70.688** | **0** |

Hive dùng MapJoin trên Tez với snapshot Sqoop gồm 5.258 ID duy nhất. Bốn tệp dữ liệu và bốn tệp thống kê đều có codec Snappy trong metadata ORC. Pig dùng `OrcStorage` trên Tez và đọc đủ 70.688 dòng. Kết quả này bao phủ bốn giờ Traffic đã được nạp vào HDFS. [Nhật ký Hive và ORC](production-result.log) · [Số dòng từ Pig](pig-result.log).

Trên dữ liệu lỗi, hai kiểu nối cho cùng kết quả ở giờ 00. Từ 10 dòng raw, Hive loại 5 dòng sai khóa, bỏ 2 dòng trùng và ghi 3 dòng sạch, trong đó 1 dòng thiếu cảm biến. Chạy lại giờ 00 bằng shuffle giữ nguyên thống kê MapJoin của giờ 01. [Nhật ký bài thử](test-result.log).
