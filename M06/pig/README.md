# M06.B · Pig Analytics trên Tez

Pig đọc trực tiếp các phân vùng ORC Snappy đã công bố của M05 bằng `OrcStorage`. Pig nhóm theo `sensor_id` và sắp xếp các mẫu 15 phút theo thời gian. UDF Java phân tích chuỗi của từng cảm biến. Mỗi lượt chạy xử lý các giờ đã có của một ngày theo giờ địa phương Madrid và lưu năm kết quả TSV dưới `/gomo/results/pig/year=YYYY/month=MM/day=DD/run_id=<id>/`. [Tài liệu OrcStorage của Apache Pig](https://pig.apache.org/docs/r0.18.0/func.html#orcstorage).

| Bài toán | Thư mục và đơn vị dòng | Cột theo thứ tự |
|---|---|---|
| B1 · Nhóm cảm biến | `sensor_groups`, một dòng mỗi ID | ID, số mẫu Clean, số mẫu lưu lượng dùng được, số mẫu độ chiếm dụng dùng được, số mẫu đủ dữ liệu xét ùn tắc, số mẫu có tín hiệu |
| B2 · Biến động theo thời gian | `traffic_variation`, một dòng mỗi mẫu | ID, thời điểm, lưu lượng, lưu lượng mẫu liền trước, chênh lệch, phần trăm chênh lệch |
| B3 · Bất thường | `anomalies`, một dòng mỗi mẫu bị gắn cờ | ID, thời điểm, lưu lượng dùng được, độ chiếm dụng, chênh lệch, cờ lỗi, cờ nội suy, danh sách lý do |
| B4 · Mức giao thông | `traffic_levels`, một dòng mỗi mẫu | ID, thời điểm, độ chiếm dụng, mức giao thông, tốc độ, giới hạn tốc độ, trạng thái xét ùn tắc |
| B5 · Giai đoạn có dấu hiệu ùn tắc | `congestion`, một dòng mỗi giai đoạn | ID, bắt đầu, kết thúc không bao gồm, số mẫu liên tiếp, thời lượng phút, độ chiếm dụng trung bình, tốc độ trung bình |

Tệp TSV không có tiêu đề. Trường rỗng biểu thị NULL. Thời điểm có định dạng `yyyy-MM-dd HH:mm:ss`. M06.B đọc trường thời gian ORC theo cách mã hóa giờ trên đồng hồ của M05, giữ được cùng thời điểm với Hive trên máy chạy Tez ở múi giờ khác.

## Tiêu chí phân tích

- **Biến động.** Lưu lượng có đơn vị xe/giờ. Giữ 0 và mẫu nội suy, bỏ mẫu lưu lượng thiếu hoặc có cờ `S` khỏi phép so sánh. Chênh lệch chỉ tính cho hai mẫu liên tiếp cách đúng 15 phút của cùng cảm biến. Phần trăm thay đổi để trống khi giá trị trước bằng 0.
- **Bất thường.** Gắn cờ khi thiếu lưu lượng hoặc độ chiếm dụng (`MISSING_INTENSITY`, `MISSING_OCCUPANCY`), có cờ lỗi nguồn `S` hoặc `E` (`SOURCE_ERROR`, `LOW_QUALITY_SOURCE`), hoặc lưu lượng đổi ít nhất 1.000 xe/giờ và ít nhất 50% so với mẫu trước (`SHARP_CHANGE`). Khi mẫu trước bằng 0, chỉ áp dụng mức tuyệt đối 1.000 xe/giờ. Một dòng có thể mang nhiều lý do.
- **Mức giao thông.** Dựa vào độ chiếm dụng tại cảm biến. `LOW` dưới 10%, `MODERATE` từ 10% đến dưới 25%, `HIGH` từ 25% trở lên. Thiếu độ chiếm dụng hoặc có cờ `S` thì gắn `UNKNOWN`. Các ngưỡng này là quy ước của bài phân tích. [Định nghĩa trường và cờ chất lượng GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO/blob/main/README.md#yearly-traffic-files-traffic_data_yyyycsv).
- **Dấu hiệu ùn tắc.** Xét mẫu có cảm biến đã khớp, cờ lỗi `N`, độ chiếm dụng và tốc độ gốc, tốc độ dương và giới hạn tốc độ dương. Tốc độ và giới hạn tốc độ dùng cùng quy ước km/h. Khi độ chiếm dụng từ 25% và tốc độ tối đa bằng một nửa giới hạn, gắn `SIGNAL`. Mẫu đủ điều kiện còn lại nhận `NO_SIGNAL`. Mẫu thiếu điều kiện nhận `INSUFFICIENT_DATA`. Ghép ít nhất hai mẫu `SIGNAL` liền nhau thành một giai đoạn từ 30 phút. Khoảng thiếu, mẫu khác trạng thái và ranh giới ngày kết thúc chuỗi. Đây là tiêu chí nhận diện dấu hiệu từ cảm biến. [Tài liệu tốc độ và độ chiếm dụng của Madrid](https://datos.madrid.es/FWProjects/egob/Catalogo/Transporte/Trafico/ficheros/Estructura_DS_Contenido_Trafico_Historico.pdf#page=4).

## Chạy và kiểm tra

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M06/pig/run.sh --date 2022-01-01
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; PYTHONPATH=. python3 -B M06/pig/test_analytics.py'
```

Trình chạy lấy danh sách giờ và số dòng từ hai bảng M05, biên dịch UDF Java rồi gọi `pig -x tez`. Năm kết quả được ghi vào vùng tạm HDFS. Chương trình đọc lại để đối chiếu số mẫu từng giờ, nhóm cảm biến, cặp mẫu liền trước và chuỗi dấu hiệu ùn tắc trước khi chuyển cả năm kết quả vào thư mục chính thức. Bỏ `--run-id` để dùng mã lượt chạy tự sinh. Mã đã công bố được giữ để tái lập kết quả, hãy dùng mã khác khi chạy lại.

```powershell
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; hdfs dfs -ls /gomo/results/pig/year=2022/month=01/day=01/run_id=m06b_20220101'
```

Kết quả Hive M06.A có thể truy vấn qua cơ sở dữ liệu `gomo_hive` và nằm dưới `/gomo/results/hive`. [Hướng dẫn M06.A](../hive/README.md).

## Kết quả trên dữ liệu đã nạp

Lượt `m06b_20220101` đọc đủ 70.688 mẫu của bốn giờ 00–03 ngày 01/01/2022. Kết quả gồm 4.418 nhóm cảm biến, 70.688 dòng biến động, 57 dòng biến động mạnh và 70.688 dòng phân loại giao thông. Trong đó có 65.327 mẫu `LOW`, 2.541 mẫu `MODERATE` và 2.820 mẫu `HIGH`.

Có 5.974 mẫu đủ điều kiện để xét dấu hiệu ùn tắc. Một mẫu đạt cả hai ngưỡng, nên không hình thành giai đoạn có ít nhất hai mẫu liên tiếp trong cửa sổ đã phân tích. Phép tính độc lập từ CSV nguồn khớp các số đếm. Bài thử ORC riêng tạo đúng một giai đoạn dài 45 phút qua ranh giới giờ. Hai tín hiệu rời nhau sau khoảng thiếu không tạo thành giai đoạn. [Nhật ký chạy thật](production-result.log) · [Nhật ký kiểm thử](test-result.log).
