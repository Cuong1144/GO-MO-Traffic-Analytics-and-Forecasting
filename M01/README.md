# M01 · Khảo sát dữ liệu GO-MO

**Có thể liên kết toàn bộ 484.701.251 bản ghi Traffic với Sensors.** Mỗi bản ghi khớp đúng một cảm biến. Có 415 cảm biến trong danh mục không xuất hiện trong ba năm khảo sát. Giữ chúng trong danh mục khi nhập MySQL.

## M01.1 · Phạm vi và tệp nguồn

Dùng nguyên trạng bốn tệp trong [data](../data/) do người dùng cung cấp, tổng cộng **18.494.283.074 byte**. Đây là phần 2022–2024 của GO-MO. [Tài liệu GO-MO của tác giả](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md) mô tả giai đoạn 2015–2024, nguồn Madrid và giấy phép CC BY 4.0. Số liệu dưới đây được tính trên bản cục bộ, chưa đối chiếu mã băm với kho công bố.

| Tệp | Byte | Bản ghi | ID khác nhau | Dòng thiếu ≥ 1 ô | Trùng khóa | Trùng toàn dòng |
|---|---:|---:|---:|---:|---:|---:|
| traffic_data_2022.csv | 5.983.042.460 | 156.786.566 | 4.552 | 14.802.473 | 0 | 0 |
| traffic_data_2023.csv | 6.163.447.637 | 161.577.596 | 4.739 | 10.074.718 | 0 | 0 |
| traffic_data_2024.csv | 6.346.889.729 | 166.337.089 | 4.810 | 10.046.982 | 0 | 0 |
| traffic_sensors.csv | 903.248 | 5.258 | 5.258 | 172 | 0 | 0 |

## M01.2 và M01.3 · Cấu trúc và từ điển dữ liệu

CSV UTF-8, dòng đầu chứa tên cột, dấu phẩy phân cách trường. Đọc Sensors bằng trình phân tích CSV hỗ trợ dấu nháy kép vì 313 giá trị `name` chứa dấu phẩy. Kiểu dưới đây dành cho dữ liệu sau chuyển đổi. [schema.json](schema.json) ghi thứ tự cột, kiểu, khả năng nhận NULL và khóa.

### Traffic · Một cảm biến tại một thời điểm

Cả ba tệp có cùng 7 cột. Mỗi năm có mốc nhỏ nhất 01/01 00:00:00 và lớn nhất 31/12 23:45:00. Mọi mốc đều đúng năm và thuộc lưới 15 phút. Phạm vi này không đảm bảo từng cảm biến có đủ 96 mốc mỗi ngày.

| Cột | Kiểu | Ô trống | Ý nghĩa và giá trị quan sát |
|---|---|---:|---|
| sensor_id | INT | 0 | Mã cảm biến, tham chiếu Sensors.id |
| entry_date | TIMESTAMP | 0 | Giờ địa phương Madrid, dạng `yyyy-MM-dd HH:mm:ss`, không kèm độ lệch UTC |
| traffic_intensity | INT | 156.658 | Lưu lượng quy đổi 0–99.999 xe/giờ. Không cộng trực tiếp bốn mức lưu lượng để tính số xe trong giờ. |
| sensor_occupancy | INT | 156.658 | Tỷ lệ thời gian cảm biến bị phương tiện chiếm dụng, 0–100% |
| avg_speed | INT | 0 | Tốc độ trung bình trong 15 phút, đơn vị km/h theo tài liệu Madrid. CSV cục bộ có giá trị 0–246. |
| read_error | STRING | 34.924.173 | Chỉ gặp N (không báo lỗi) và ô trống. Tài liệu còn định nghĩa E (chất lượng thấp) và S (lỗi bị loại khỏi tổng hợp). |
| is_interpolated | STRING | 0 | Mã nội suy, giữ các số 0 đầu |

Theo [quy ước nội suy GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md), ba vị trí lần lượt chỉ lưu lượng, độ chiếm dụng và tốc độ. Trong mẫu ba năm, `0` là không nội suy, `010` chỉ nội suy độ chiếm dụng, `001` chỉ nội suy tốc độ và `111` nội suy cả ba. Không ép mã sang số.

### Sensors · Một dòng cho mỗi cảm biến

| Cột | Kiểu | Ô trống | Ý nghĩa và giá trị quan sát |
|---|---|---:|---|
| id | INT | 0 | Khóa chính, có cả ID 0 |
| element_type | STRING | 0 | Nhóm điểm đo gồm URB (4.800), M30 (327), other (131) |
| district | INT | 120 | Mã quận Madrid, 1–21 |
| internal_code | STRING | 0 | Mã nội bộ, ví dụ `05FT10PM01`. Chỉ có 5.171 giá trị khác nhau. |
| name | STRING | 28 | Mô tả điểm đo, dài nhất 119 ký tự |
| utm_x | DOUBLE | 0 | Tọa độ Đông UTM 30N, mét |
| utm_y | DOUBLE | 0 | Tọa độ Bắc UTM 30N, mét |
| longitude | DOUBLE | 115 | Kinh độ WGS84, độ |
| latitude | DOUBLE | 115 | Vĩ độ WGS84, độ |
| lanes | INT | 7 | Số làn đường, 1–7 |
| max_speed | INT | 7 | Giới hạn tốc độ của đoạn đường, 10–120 |
| osm_name | STRING | 35 | Tên đường trên OpenStreetMap |

Tệp Sensors cục bộ có 12 trường, gồm các thuộc tính đoạn đường bổ sung từ OpenStreetMap. Hồ sơ dùng tiêu đề CSV cục bộ, trong đó thiếu trường `max_capacity` được nêu ở thẻ dữ liệu. Trường `max_speed` mô tả đoạn đường. Bảng Sensors hiện có không kèm khả năng đo hoặc ngày hiệu lực theo cảm biến. [Tài liệu nguồn Madrid](https://datos.madrid.es/ru/dataset/208627-0-transporte-ptomedida-historico/resource/208627-81-transporte-ptomedida-historico/download/208627-81-transporte-ptomedida-historico.pdf#page=4) · [Thẻ dữ liệu GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#sensor-metadata-file-traffic_sensorscsv).

## M01.4 · Chất lượng dữ liệu

Ô rỗng được tính là thiếu. Dòng thiếu được đếm một lần dù thiếu nhiều cột. Không tính tiêu đề, không coi số 0 hay ký hiệu `-` là NULL. Trùng lặp là số dòng vượt quá lần xuất hiện đầu tiên. Thống kê thiếu chỉ xét bản ghi hiện hữu.

| Năm | Thiếu lưu lượng | Thiếu độ chiếm dụng | Thiếu read_error | Tốc độ bằng 0 |
|---|---:|---:|---:|---:|
| 2022 | 0 | 0 | 14.802.473 | 143.094.586 |
| 2023 | 3.015 | 3.015 | 10.074.718 | 147.902.897 |
| 2024 | 153.643 | 153.643 | 10.046.982 | 152.805.005 |
| Tổng | 156.658 | 156.658 | 34.924.173 | 443.802.488 |

**91,56% bản ghi có tốc độ bằng 0.** Tài liệu GO-MO cho biết chỉ một số cảm biến cung cấp tốc độ. Trước khi tính tốc độ trung bình hoặc suy luận ùn tắc ở M05–M06, cần kiểm tra khả năng đo tốc độ theo cảm biến. Giữ nguyên số 0 và các cực trị như 99.999 xe/giờ để kiểm tra. Không tự gán N cho cờ lỗi trống.

## M01.5 · Khóa liên kết

- `Sensors.id` có 5.258 giá trị duy nhất, không thiếu. Quan hệ từ Traffic sang Sensors là nhiều–một qua `Traffic.sensor_id = Sensors.id`.
- Cả ba năm đều khớp 100% theo dòng. Tổng cộng 4.843/4.843 ID Traffic có trong danh mục. [profile.json](profile.json) liệt kê 415 ID chỉ có ở Sensors trong `unused_sensor_ids`.
- Khóa ứng viên của Traffic là `(sensor_id, entry_date)`. Trình quét đánh dấu từng mốc theo cảm biến, độc lập với thứ tự dòng. Các năm không giao nhau. Khi khóa duy nhất thì cũng không thể có hai dòng giống hệt nhau.

## M01.6 · Quy ước triển khai và tái lập

Giữ nguyên CSV ở vùng Raw. Chuyển trường rỗng thành NULL trước khi ép kiểu. Các trường district, lanes và max_speed có dạng như `7.0`, cần kiểm tra phần lẻ bằng 0 trước khi chuyển sang INT. Dùng INT cho hai khóa ID trong phạm vi bản cục bộ, giữ mã nội bộ dạng chuỗi. Dùng km/h cho `avg_speed` theo đặc tả trường `vmed` của Madrid. `max_speed` trong schema vẫn dùng quy ước km/h cho giá trị từ OpenStreetMap. Giữ thời gian địa phương Europe/Madrid khi phân vùng. Tệp có các nhóm theo cảm biến nên M02 cần sắp xếp hoặc gom theo thời gian khi phát lô. [Đặc tả Madrid, trang 4](https://datos.madrid.es/ru/dataset/208627-0-transporte-ptomedida-historico/resource/208627-81-transporte-ptomedida-historico/download/208627-81-transporte-ptomedida-historico.pdf#page=4).

Chạy từ thư mục gốc dự án với Python 3.10+ và g++ hỗ trợ C++20 trên PATH.

```powershell
python -B M01/profile_gomo.py
```

[Python](profile_gomo.py) đọc Sensors, biên dịch [trình quét C++](scan.cpp) vào thư mục tạm và chạy đồng thời ba năm. Trình quét chuyên cho Traffic có bảy trường đơn giản, không có chuỗi trích dẫn. Sai tiêu đề, số cột, kiểu số hoặc mốc thời gian sẽ làm quá trình dừng. Lệnh mặc định ghi lại [profile.json](profile.json) và thư mục [coverage](coverage/). Dùng `--data-dir` và `--output-dir` để chọn đường dẫn khác. Manifest được ghi sau các CSV và chứa SHA-256 của từng CSV, `profile.json` và tệp Sensors. Khi nạp nhiều tệp cùng nhau, kiểm tra các mã băm với manifest.

## M01.7 · Hồ sơ độ phủ và khả năng đo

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

| Năm | Số 0 lưu lượng hợp lệ | Số 0 độ chiếm dụng hợp lệ | Tốc độ 0, khả năng đo chưa rõ | Tốc độ 0, cặp đã có bằng chứng đo |
|---|---:|---:|---:|---:|
| 2022 | 2.400.947 | 34.105.399 | 142.539.445 | 555.141 |
| 2023 | 2.411.942 | 36.294.358 | 147.418.228 | 484.669 |
| 2024 | 2.685.472 | 38.806.857 | 152.493.902 | 311.103 |
| **Tổng** | **7.498.361** | **109.206.614** | **442.451.575** | **1.350.913** |

Có **416 cảm biến** có bằng chứng đo tốc độ trong ít nhất một tháng, gồm 291 M30 và 125 `other`. Có 12.650 cặp cảm biến–tháng với bằng chứng đo tốc độ và 33.693.364 mẫu tốc độ dương đủ điều kiện. Toàn bộ 443.802.488 số 0 tốc độ được ghi vào hai nhóm ở bảng trên. Trong các cửa sổ kỳ vọng suy từ quan sát, hồ sơ ghi nhận các khoảng thiếu quan sát hợp lệ tại những mốc đã có dòng CSV. [Tổng đối chiếu theo năm và chỉ số](coverage/manifest.json).

## M01.8 · Quy tắc cho M09

Tập huấn luyện gồm 2022–2023, xác thực từ tháng 1 đến tháng 6/2024, kiểm thử từ tháng 7 đến tháng 12/2024. Quy tắc xử lý cờ, số 0, giới hạn khả năng đo và giờ đổi mùa được mô tả cùng điều kiện sử dụng số liệu khi đánh giá. [Bảng quy tắc](quality_rules.md) · [Biên chia tập](splits.json).

## Nghiệm thu

Chạy từ thư mục gốc dự án.

```powershell
python -B -m unittest discover -s M01 -p test_profile_gomo.py -v
```

- **M01.1–M01.6** · Quét lại 484.701.251 dòng Traffic và 5.258 dòng Sensors. Toàn bộ thống kê cũ khớp từng trường, gồm số dòng rỗng, phân bố cờ, số 0, trùng lặp và kết quả liên kết 100% theo dòng. Các tiêu đề CSV khớp schema. Bổ sung xác nhận đơn vị tốc độ đo từ đặc tả Madrid.
- **M01.7–M01.8** · Tổng số dòng, giá trị có mặt và số 0 của từng chỉ số trong hồ sơ tháng khớp thống kê CSV theo năm. Kiểm tra độc lập 36 tổ hợp từ CSV gốc cho cảm biến 1001 và 3395 trong tháng 3 và tháng 10 của cả ba năm. Số 0, quan sát hợp lệ, số mốc kỳ vọng và khoảng trống khớp hồ sơ. Có 55.016 dòng raw gắn nhãn giờ không tồn tại mùa xuân và 55.608 dòng gắn nhãn giờ mơ hồ mùa thu. Bảy kiểm thử tự động đạt, gồm các trường hợp không có dòng, phân loại cờ từng bit, giờ đổi mùa, số 0, khóa trùng và metadata có hiệu lực.
