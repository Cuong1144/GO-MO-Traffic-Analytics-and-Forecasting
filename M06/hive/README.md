# M06.A · Hive Analytics trên Tez

M06.A đọc các phân vùng đã công bố của `gomo_clean.traffic_enriched` và dùng `gomo_clean.traffic_quality` để xác định và đối chiếu các giờ đầu vào. Mỗi lần chạy xử lý các giờ đã có của một ngày theo giờ địa phương Madrid. Hive ghi năm bảng External ORC nén Snappy theo ngày dưới `/gomo/results/hive`.

| Bài toán | Bảng trong `gomo_hive` và thư mục HDFS tương ứng | Nội dung |
|---|---|---|
| A1 · Theo giờ | `hourly_traffic` | Lượt xe ước tính theo giờ, số mẫu dùng được, các cờ chất lượng và tổng của nhóm cảm biến có độ phủ đầy đủ |
| A2 · Theo ngày | `daily_traffic` | Tổng các giờ có dữ liệu, danh sách các giờ đã xử lý và thống kê mẫu |
| A3 · Giờ cao điểm | `peak_hours` | Xếp hạng giờ theo tổng lượt xe của cùng một nhóm cảm biến, với hạng 1 là cao nhất |
| A4 · So sánh vị trí | `location_comparison` | Một dòng cho mỗi ID cảm biến, kèm tên, quận, tọa độ, độ phủ, lượt xe và lưu lượng trung bình trên các mẫu dùng được |
| A5 · Xếp hạng vị trí | `top_locations` | Mười hạng đầu của các cảm biến đã khớp thông tin vị trí và có độ phủ đầy đủ trong cửa sổ |

## Cách tính

- Mỗi giá trị `traffic_intensity` có đơn vị xe/giờ và đại diện cho một khoảng 15 phút. Lượt xe ước tính trong khoảng bằng `traffic_intensity / 4`. Giữ phần thập phân khi cộng. Tổng trên nhiều cảm biến là **lượt xe qua điểm đo**. Một xe đi qua nhiều điểm có thể được tính nhiều lần. [Từ điển trường GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#yearly-traffic-files-traffic_data_yyyycsv).
- Giữ giá trị 0, bỏ lưu lượng thiếu và dòng có cờ `S` khỏi phép tính. Giữ mẫu có cờ `E` hoặc cờ lỗi rỗng và đếm riêng. Mẫu nội suy lưu lượng được giữ và đếm theo chữ số đầu của `is_interpolated`. Ví dụ `010` chỉ nội suy độ chiếm dụng. Các cờ chất lượng có thể cùng xuất hiện trên một mẫu. Khi một nhóm không có mẫu dùng được, số lượt và lưu lượng trung bình nhận NULL. [Cờ chất lượng và nội suy GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#interpolation-flag-is_interpolated).
- A1 và A2 cộng các mẫu dùng được, không ngoại suy qua khoảng thiếu. `included_hours` cho biết các giờ thực sự được xử lý. A3 chỉ dùng các cảm biến có đủ bốn mẫu dùng được trong từng giờ đã công bố. Khi tập này rỗng, bảng giờ cao điểm rỗng. A2 chỉ đại diện cho các giờ nằm trong `included_hours`, kể cả khi chỉ nạp một phần ngày.
- A4 tính độ phủ bằng số mẫu dùng được chia cho bốn lần số giờ đã công bố. Lưu lượng trung bình có đơn vị xe/giờ và bằng trung bình các mẫu dùng được theo cảm biến. Lấy thông tin vị trí từ lần ghi đã khớp mới nhất trong cửa sổ. ID không khớp vẫn có kết quả lưu lượng với thông tin vị trí rỗng. A5 xếp hạng theo lượt xe với cùng số mẫu kỳ vọng và giữ đồng hạng. Nếu nhiều cảm biến cùng hạng 10, bảng có thể có hơn 10 dòng.

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M06/hive/run.sh --date 2022-01-01
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; PYTHONPATH=. python3 -B M06/hive/test_analytics.py'
```

Trình chạy kiểm tra hai bảng M05 đã công bố cùng các giờ đầu vào. Chạy lại cùng ngày tính lại cả năm bảng và ghi đè phân vùng ngày đó. Nếu quá trình bị gián đoạn, chạy lại cùng ngày để hoàn tất kết quả. Sau khi ghi, chương trình đọc lại bằng Hive, đối chiếu tổng theo giờ, theo ngày và theo vị trí, kiểm tra hạng và đọc metadata ORC của từng thư mục kết quả.

```sql
SELECT clock_hour, peak_rank, complete_panel_sensors, panel_passages
FROM gomo_hive.peak_hours
WHERE `year`='2022' AND `month`='01' AND `day`='01'
ORDER BY peak_rank, clock_hour;

SELECT location_rank, sensor_id, name, estimated_passages, mean_rate_veh_per_hour
FROM gomo_hive.top_locations
WHERE `year`='2022' AND `month`='01' AND `day`='01'
ORDER BY location_rank, sensor_id;
```

## Kết quả trên dữ liệu đã nạp

Ngày 01/01/2022 có bốn giờ đã công bố trong HDFS Clean, với 70.688 mẫu dùng được từ 4.418 cảm biến. Cả 4.418 cảm biến có đủ mẫu cho cả bốn giờ.

| Giờ Madrid | Lượt xe ước tính qua điểm đo | Hạng cao điểm |
|---|---:|---:|
| 00 | 538.323,25 | 4 |
| 01 | 1.535.548,75 | 1 |
| 02 | 1.181.738,50 | 2 |
| 03 | 662.249,50 | 3 |
| **Tổng bốn giờ** | **3.917.860,00** | |

Cảm biến `6647` (PM10212) đứng đầu trong cửa sổ, với 11.828,50 lượt ước tính và lưu lượng trung bình 2.957,125 xe/giờ. Tổng theo giờ, tổng cửa sổ, hạng cao điểm và mười vị trí đứng đầu khớp phép tính độc lập từ CSV nguồn. Đọc lại bằng Hive xác nhận đủ năm bảng, với số dòng lần lượt là 4, 1, 4, 4.418 và 10. Metadata của cả năm tệp ORC xác nhận nén Snappy. [Nhật ký chạy thật](production-result.log).

Bài thử cô lập xác nhận cách quy đổi khoảng 15 phút, loại mẫu thiếu và cờ `S`, giữ và đếm mẫu nội suy, xử lý độ phủ không đồng đều, giữ đồng hạng và chọn thông tin vị trí mới nhất. Trong bài thử, một cảm biến có số đo cao nhưng thiếu mẫu làm tăng tổng giờ của mạng, đồng thời được loại khỏi nhóm dùng để so sánh giờ cao điểm và bảng xếp hạng vị trí. [Nhật ký kiểm thử](test-result.log).
