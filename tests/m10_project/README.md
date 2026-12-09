# GOMO-M10-02 · Chạy lại từ CSV dự án đến M10

Ca thử dùng dữ liệu Traffic từ `data/traffic_data_2022.csv` trong ba giờ 01, 02 và 03 ngày 01/01/2022. Flume nạp mới lô Traffic vào HDFS. Trong cùng workflow Oozie thử nghiệm, Sqoop đọc snapshot MySQL của danh mục `data/traffic_sensors.csv`, M04 đăng ký Raw, M05 làm sạch bằng Hive/Tez, rồi Verify Clean chuyển quyền chạy sang M10. Raw, Clean, Forecast và các bảng Hive của ca thử nằm dưới định danh riêng.

## Chạy trên GO-MO

Từ gốc dự án trong WSL, dùng runtime Python của GO-MO và bộ phụ thuộc M10 đã dùng cho GOMO-M10-01.

```bash
bash tests/m10_project/run.sh --evidence tests/runtime/m10_project_replay
```

Lệnh trên lọc ba giờ từ CSV cả năm. Có thể dùng `--traffic <tệp đã lọc>` cùng `--extract` nếu đầu vào đã chứa đủ ba giờ và bỏ tiêu đề. Thư mục `--evidence` cần là đường dẫn mới.

## Tiêu chí đạt

- Flume ghi đúng SHA-256 và số dòng của từng giờ. Danh mục Sqoop khớp nội dung CSV Sensors.
- Oozie báo `SUCCEEDED` với các action `refresh-sensors`, `plan-clean`, `clean-traffic`, `verify-clean` và `forecast` đều `OK`.
- `_CLEAN_READY` mang ID của đúng workflow vừa chạy. Forecast tham chiếu marker đó trong cả ba giờ đầu vào và có `_FORECAST_READY` hợp lệ.
- Hive đọc đủ **53.268 dòng**, mỗi mốc có **4.439 ID duy nhất**. Dự báo xuất phát từ mốc chốt 03:45 và trải từ 04:00 đến 06:45 theo giờ Madrid.

Thư mục minh chứng chứa checksum đầu vào, log Flume, ID và trạng thái action Oozie, manifest Clean và Forecast, bảng đối chiếu theo 12 mốc và `acceptance.json` khi ca đạt.

**Kết quả GO-MO ngày 09/12/2026** — GOMO-M10-02 đạt với 53.016 dòng Traffic, 5.258 cảm biến nhập qua Sqoop, 53.016 dòng Clean và 53.268 dòng dự báo đọc lại từ Hive. Oozie chạy `forecast` sau khi `verify-clean` hoàn thành trong cùng workflow `0000001-261209014443226-oozie-gomo-W`. Lượt thành công dùng launcher 512 MiB cho các bước nguồn và Clean, AM Sqoop 512 MiB, và launcher 1.024 MiB cho M10. [Biên bản nghiệm thu](../runtime/m10_project_20261209/run-2/acceptance.json) · [Trạng thái từng action](../runtime/m10_project_20261209/run-2/oozie-actions.json)

## GOMO-M10-03 · Mất kết nối và lỗi gói cảm biến

Bài thử lấy 53.016 bản ghi nguồn của GOMO-M10-02 và truyền bảy mẫu của cảm biến 1001 qua TCP loopback. Trình thử đóng kết nối giữa thân gói, gửi lại qua kết nối mới, gửi thân 0 byte và thay đổi dữ liệu trước khi gửi. Sổ gửi ghi khóa `(sensor_id, entry_date)`, số byte và SHA-256 theo lần truyền để làm mốc đối chiếu.

| Ca | Tiêu chí kiểm tra |
| --- | --- |
| Mất kết nối rồi gửi lại đủ | Chỉ có một dòng đúng trong Hive và mask đầu vào bằng 1. |
| Mất kết nối giữa gói, thiếu lượt gửi lại | Khóa vắng trong Hive và mask đầu vào bằng 0. Một kiểm thử riêng đưa hàng CSV cụt vào M02 để xác nhận lỗi số trường. |
| Thân gói rỗng, 0 byte | Khóa vắng trong Hive và mask đầu vào bằng 0. |
| Trường độ chiếm dụng rỗng | M05 giữ khóa và ghi `NULL` cho trường thiếu. M10 che cả cặp số đo của mốc đó. |
| Lưu lượng hỏng thành ký tự chữ | M05 giữ khóa và ghi `NULL` cho trường hỏng. M10 che cả cặp số đo của mốc đó. |
| Lưu lượng đổi thành một số hợp lệ khác | Hive và M10 nhận giá trị đã đổi. Đối chiếu với sổ gửi phát hiện sai giá trị tại cả hai điểm. |
| Hai chỉ số có giá trị 0 hợp lệ | Hive giữ cặp `(0, 0)` và mask đầu vào bằng 1. |

Lệnh chạy từ gốc dự án trên WSL GO-MO.

```bash
bash tests/m10_project/run_faults.sh --evidence tests/runtime/m10_faults_replay
```

Lệnh chạy Flume, Hive Raw, M05 Clean và M10 trong vùng thử HDFS/Hive riêng, dùng danh mục Sensors Sqoop đã công bố. Có thể truyền `--source data/traffic_data_2022.csv` để đọc trực tiếp CSV năm. `hive-gate.json` đối chiếu toàn bộ khóa và hai trường đo trong Clean. `model-gate.json` đối chiếu tập khóa của checkpoint ngay trước chuẩn hóa. `model-mask.json` ghi mask thực tế đi vào mô hình. Lượt quan sát ghi lại quyết định chặn tại hai điểm rồi cho hệ thống chạy tiếp để quan sát đầu ra. Truyền `--stop-at-gate hive` để dừng tại Hive hoặc `--stop-at-gate model` để dừng trước suy luận.

Với một giờ Raw đã công bố từ GOMO-M10-03, tham số `--late-root` chạy riêng ca gửi bù gói mất ở 01:30. Trình thử đưa nội dung đã bổ sung cho bước lập kế hoạch M02 và kiểm tra quyết định từ chối khi nội dung khác phiên bản đã công bố. [Kết quả gửi bù](../runtime/m10_faults_20261209/late-retry/m02-late-retry.json)

**Kết quả GO-MO ngày 09/12/2026** — Hive có 53.014/53.016 khóa dự kiến. Hai dòng thiếu trường giữ khóa và ghi `NULL`. M10 nhận 52.688/52.692 mốc có đủ hai chỉ số trong tập từ sổ gửi khớp checkpoint. Lưu lượng bị đổi từ 1968 sang 7968 vẫn có mask 1. Đối chiếu sổ gửi phát hiện năm sai lệch ở mỗi chốt. Lượt quan sát công bố đủ 53.268 dòng dự báo và xác minh được `_FORECAST_READY`. [Hive Clean](../runtime/m10_faults_20261209/hive-gate.json) · [Đầu vào M10](../runtime/m10_faults_20261209/model-gate.json) · [Mask thực tế](../runtime/m10_faults_20261209/model-mask.json) · [Biên bản](../runtime/m10_faults_20261209/acceptance.json)
