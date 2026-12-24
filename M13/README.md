# M13 · Phát số đo vào Kafka

> V2 dùng topic Raw riêng theo lượt. Các lệnh phát trực tiếp vào topic cố định bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

M13 dùng [producer M12](../M12/clients.py) để gửi JSON UTF-8 vào `gomo.traffic.raw`. Chạy từ gốc dự án trong PowerShell sau khi dựng M12. Các lệnh dưới đây gửi dữ liệu vào topic thật. Dùng tên luồng khác cho từng bộ dữ liệu độc lập.

## Mô phỏng theo phút

```powershell
wsl -d GO-MO -u gomo -- bash M13/run.sh simulate --stream demo --start 2022-01-01T03:00:00+01:00 --minutes 15 --speed 60 --preview /var/lib/gomo/m13-demo.json
```

Mặc định đọc toàn bộ ID theo thứ tự checkpoint `model_du_bao/best_model.pt` bằng Python CPU của M00. Chọn tệp bằng `--checkpoint`, chọn N ID đầu bằng `--sensors N`. M13 dùng công thức tạo số đo của M02 và gắn ID thật trong checkpoint. Với checkpoint hiện tại, 15 phút tạo 66.585 sự kiện mô phỏng. Lô này chỉ đủ thời lượng cho một mốc W2. W3 cần 12 mốc 15 phút.

## Phát lại CSV

```powershell
wsl -d GO-MO -u gomo -- bash M13/run.sh replay data/traffic_data_2022.csv --stream madrid2022 --start 2022-01-01T03:00 --end 2022-01-01T04:00 --speed 900 --preview /var/lib/gomo/m13-demo.json
```

Khoảng chọn gồm đầu và loại cuối. M13 quét toàn bộ CSV vì mỗi cảm biến có một chuỗi thời gian riêng. SQLite tạm lưu các dòng trong khoảng chọn, sắp theo thời điểm UTC, ID và thứ tự dòng gốc trước khi gửi. Dùng `--scratch` để chọn thư mục chứa cơ sở dữ liệu tạm. Dành chỗ cho cả dữ liệu và bước sắp xếp trên đĩa. Khi phát dài ngày, nên chia theo khoảng và theo dõi dung lượng còn lại của Kafka.

Thời gian thiếu độ lệch UTC được hiểu theo Europe/Madrid. Mặc định chương trình dừng khi gặp giờ không tồn tại hoặc trùng giờ do đổi giờ mùa hè. Dùng `--dst-rejects /var/lib/gomo/madrid-dst.csv` để tách các dòng đó vào tệp mới và tiếp tục. Có thể bổ sung độ lệch UTC đã xác minh rồi phát lại các dòng này.

`--speed 0` (mặc định) phát nhanh nhất có thể. `1` giữ khoảng cách thời gian thực, `60` rút một phút xuống một giây, `900` rút 15 phút xuống một giây. Tốc độ chỉ điều chỉnh thời gian chờ giữa các mốc. Kafka giữ thứ tự trong từng partition. Consumer cần xử lý theo `event_time` khi ghép nhiều partition.

## Nhận số đo cảm biến

Nếu cảm biến đếm xe, bổ sung `"units":{"traffic_intensity":"vehicles","sensor_occupancy":"%","avg_speed":"km/h"}` và `"observation_seconds":30` cho khoảng 30 giây. G02 và G01 quy đổi sang xe/giờ trước khi tổng hợp.

```powershell
'{"sensor_id":1001,"event_time":"2022-01-01T03:00:00+01:00","interval_min":1,"traffic_intensity":408,"sensor_occupancy":1,"avg_speed":61,"read_error":"N","is_interpolated":"010"}' | wsl -d GO-MO -u gomo -- bash M13/run.sh sensor --stream madrid
```

Mỗi dòng stdin là một đối tượng JSON như trên. Chế độ này chờ Kafka xác nhận từng dòng. Thời điểm phải nằm đúng lưới 1 hoặc 15 phút. Số đo có thể là số nguyên hoặc `null`. Nguồn trực tiếp giữ thứ tự đến, kể cả bản đến muộn.

## Hợp đồng sự kiện v1

| Trường | Quy ước |
|---|---|
| `schema_version`, `source`, `stream_id` | Phiên bản 1. Tiền tố `sim_`, `history_` hoặc `sensor_` tự động tách nguồn. |
| `event_id` | SHA-256 của JSON chuẩn hóa trước khi thêm ID và `ingested_at`. Phát lại cùng dữ liệu giữ nguyên ID. Sửa số đo hoặc cờ làm thay đổi ID. |
| `sensor_id` | Số nguyên trong JSON. Khóa Kafka là chuỗi chữ số UTF-8 của ID. |
| `event_time`, `ingested_at` | Thời điểm đo và thời điểm đưa vào producer, đều ISO 8601 theo UTC. Báo cáo chuyển sang giờ Madrid. |
| `interval_min`, `w1_eligible`, `w2_mode` | Nguồn phút dùng `1, true, aggregate`. CSV lịch sử dùng `15, false, passthrough` để G04 giữ nguyên mốc. |
| `traffic_intensity`, `sensor_occupancy`, `avg_speed`, `units` | Lưu lượng quy đổi xe/giờ, độ chiếm dụng %, tốc độ km/h. Giữ nguyên số 0. |
| `read_error`, `is_interpolated` | Cờ nguồn dạng chuỗi, giữ các số 0 đầu. Trường trống chuyển thành `null`. |

G02 cần phân biệt phát lại và xung đột bằng khóa `(stream_id, sensor_id, event_time, interval_min)` cùng `event_id`. Producer kiểm tra phản hồi Kafka. Nếu lệnh lỗi giữa chừng, các bản đã xác nhận vẫn tồn tại. M13 không tự loại trùng giữa các lần chạy.

## Xem trên M11

Dùng cùng đường dẫn `--preview` ở lệnh phát và `--raw-preview` ở M11.

```powershell
wsl -d GO-MO -u gomo -- bash M11/run.sh --db /var/lib/gomo/m13-preview.sqlite --read-only --raw-preview /var/lib/gomo/m13-demo.json --port 8767
```

Mở [dashboard](http://127.0.0.1:8767/). M13 thay tệp JSON sau khi Kafka xác nhận mỗi mốc, hoặc từng dòng cảm biến. M11 hiển thị mẫu thô cuối cùng, độ phân giải, giờ Madrid và số bản đã gửi trong lượt này. Dùng một tệp riêng cho mỗi producer chạy đồng thời. Phần xem trước không ghi vào SQLite. Thống kê phút hiện tại của M11 tiếp tục nhận lô phút HDFS. G03 và G04 thuộc M14.

## Kiểm thử trên GO-MO

```powershell
wsl -d GO-MO -u gomo -- env PYTHONPATH=.:tests /opt/gomo/kafka-python/bin/python -B -m unittest -v test_m13
wsl -d GO-MO -u gomo -- env PYTHONPATH=. /opt/gomo/kafka-python/bin/python -B tests/check_m13.py
```

[Kiểm thử tích hợp](../tests/check_m13.py) tạo và dọn một topic riêng. Ngày 12/12/2026 đã đọc lại 66.750 sự kiện gồm 66.585 số đo mô phỏng, 164 số đo lịch sử trong một giờ chọn từ 120.000 dòng đầu CSV 2022 và một mẫu cảm biến JSON. Đã kiểm tra khóa, ba partition, thứ tự thời gian theo luồng trong từng partition và offset cuối topic Raw thật không đổi. Kết quả trên máy GO-MO (`tests/runtime/m13/acceptance.json`) · Mẫu lịch sử trên M11 (`tests/runtime/m13/history.json`)
