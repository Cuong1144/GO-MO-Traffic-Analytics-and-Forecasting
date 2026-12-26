# M01 · Kiểm tra dữ liệu Madrid

[profile_gomo.py](profile_gomo.py) kiểm tra khóa và cấu trúc CSV. [coverage_gomo.py](coverage_gomo.py) tổng hợp khả năng đo theo cảm biến, tháng và chỉ số cho [M03](../M03/README.md) và [M09](../M09/README.md).

**Có thể liên kết toàn bộ 484.701.251 bản ghi Traffic với Sensors.** Mỗi bản ghi khớp đúng một cảm biến. Có 415 cảm biến trong danh mục không xuất hiện trong ba năm khảo sát. Giữ chúng trong danh mục khi nhập MySQL.

## Dữ liệu nguồn

Đặt bốn tệp [GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO) trong `data/`. Số liệu bên dưới thuộc bộ CSV 2022–2024 đã khảo sát.

| Tệp | Byte | Bản ghi | ID khác nhau | Dòng thiếu ≥ 1 ô | Trùng khóa | Trùng toàn dòng |
|---|---:|---:|---:|---:|---:|---:|
| traffic_data_2022.csv | 5.983.042.460 | 156.786.566 | 4.552 | 14.802.473 | 0 | 0 |
| traffic_data_2023.csv | 6.163.447.637 | 161.577.596 | 4.739 | 10.074.718 | 0 | 0 |
| traffic_data_2024.csv | 6.346.889.729 | 166.337.089 | 4.810 | 10.046.982 | 0 | 0 |
| traffic_sensors.csv | 903.248 | 5.258 | 5.258 | 172 | 0 | 0 |

CSV UTF-8, dòng đầu chứa tên cột, dấu phẩy phân cách trường. Đọc Sensors bằng trình phân tích CSV hỗ trợ dấu nháy kép vì 313 giá trị `name` chứa dấu phẩy. [schema.json](schema.json) ghi thứ tự cột, kiểu, khả năng nhận NULL và khóa.

## Tái lập

Chạy từ thư mục gốc dự án với Python 3.10+ và g++ hỗ trợ C++20 trên PATH.

```powershell
python -B M01/profile_gomo.py
```

[Python](profile_gomo.py) đọc Sensors, biên dịch [trình quét C++](scan.cpp) vào thư mục tạm và chạy đồng thời ba năm. Trình quét chuyên cho Traffic có bảy trường đơn giản, không có chuỗi trích dẫn. Sai tiêu đề, số cột, kiểu số hoặc mốc thời gian sẽ làm quá trình dừng. Lệnh mặc định ghi lại [profile.json](profile.json) và thư mục [coverage](coverage/). Dùng `--data-dir` và `--output-dir` để chọn đường dẫn khác. Manifest được ghi sau các CSV và chứa SHA-256 của từng CSV, `profile.json` và tệp Sensors. Khi nạp nhiều tệp cùng nhau, kiểm tra các mã băm với manifest.

## Đọc kết quả

Quét toàn bộ CSV từ **01/01/2022 00:00 đến 31/12/2024 23:45 theo giờ Madrid**. Danh mục có **567.864** dòng, gồm 5.258 cảm biến × 3 chỉ số × 36 tháng. Khóa là `(sensor_id, metric, month)`. Có cả các cảm biến trong danh mục không phát sinh Traffic. [CSV 2022](coverage/2022.csv) · [CSV 2023](coverage/2023.csv) · [CSV 2024](coverage/2024.csv) · [Manifest và tổng đối chiếu](coverage/manifest.json).

| Trường CSV | Cách đọc |
|---|---|
| `capability`, `evidence`, `evidence_source` | `supported` nếu có số đo đạt quy tắc trong tháng hoặc metadata hiệu lực. `unsupported` nếu metadata xác nhận ngoài khả năng đo. Còn lại là `unknown`. Với tốc độ, bằng chứng từ quan sát phải là giá trị dương. |
| `split`, `in_sensors` | Tập theo thời gian của tháng và cờ ID có trong CSV Sensors. |
| `calendar_slots` | Số nhãn 15 phút trong tháng sau khi loại nhãn giờ đổi mùa. Dùng làm mốc so sánh theo lịch. |
| `source_rows`, `source_values`, `raw_zeros`, `raw_zero_ratio` | Dòng CSV, số giá trị có mặt, số giá trị 0 và tỷ lệ `raw_zeros / source_values`. Các số raw tính cả dòng tại giờ đổi mùa nếu nguồn có ghi. `source_rows` được lặp theo chỉ số, nên chỉ cộng trong cùng một chỉ số để đối chiếu Traffic. |
| `first_observed`, `last_observed`, `expected_slots` | Hai đầu cửa sổ có bằng chứng của chỉ số trong tháng. Số mốc kỳ vọng tính cả hai đầu và loại giờ đổi mùa. Trống nếu chưa suy được cửa sổ, kể cả khi metadata xác nhận khả năng đo nhưng thiếu quan sát. Bằng 0 khi `unsupported`. |
| `observed_slots`, `coverage_ratio`, `valid_zeros`, `valid_zero_ratio` | Số mốc quan sát hợp lệ, tỷ lệ `observed_slots / expected_slots`, số 0 hợp lệ và tỷ lệ `valid_zeros / observed_slots`. Tỷ lệ để trống khi thiếu mẫu số hoặc mẫu số bằng 0. |
| `unknown_capability_zeros`, `unsupported_zeros`, `unresolved_speed_zeros`, `other_excluded_zeros` | Số 0 raw tương ứng với khả năng đo chưa rõ, ngoài khả năng đo, tốc độ 0 ở cặp đã xác nhận có đo, và các số 0 còn lại bị loại. Tổng bốn nhóm cộng `valid_zeros` bằng `raw_zeros`. |
| `absent_row_slots`, `unobserved_present_slots` | Số mốc trong cửa sổ kỳ vọng thiếu cả dòng và số mốc có dòng nhưng thiếu quan sát hợp lệ. Tổng hai cột cộng `observed_slots` bằng `expected_slots` khi có cửa sổ kỳ vọng. |
| `gap_count`, `longest_gap_slots`, `longest_gap_start` | Số chuỗi thiếu liên tiếp, số mốc trong chuỗi dài nhất và thời điểm bắt đầu chuỗi đó, ưu tiên chuỗi xuất hiện sớm hơn nếu bằng nhau. Chuỗi dừng ở biên tháng và giờ đổi mùa. Các thống kê khoảng trống để trống nếu chưa suy được cửa sổ. |

Metadata tùy chọn được nạp qua `--capabilities`. Tiêu đề CSV là `sensor_id,metric,valid_from,valid_until,capability,source`. Dùng ngày ISO vào đầu tháng, với `valid_until` là biên loại trừ. Giá trị `capability` nhận `supported` hoặc `unsupported` và `source` ghi tham chiếu nguồn của kết luận. Dùng một kết luận cho mỗi cặp cảm biến–chỉ số–tháng. Bản nghiệm thu dựa trên quan sát vì tệp Sensors đi kèm không có metadata đo theo thời gian.

[Schema](schema.json) · [Hồ sơ nguồn](profile.json) · [Quy tắc và chia tập](quality_rules.md) · [Danh mục](coverage/manifest.json)

## Kiểm thử

```powershell
python -B -m unittest discover -s M01 -p test_profile_gomo.py -v
```
