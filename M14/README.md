# M14 · Làm sạch và tổng hợp theo thời điểm đo

> V2 dùng G02–G04 với Kafka riêng theo lượt. Cả G05 và G08 đọc W2. Các lệnh chạy worker riêng bên dưới thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Ba worker dùng Kafka M12, mỗi nhóm một consumer giữ cả ba partition trên WSL2. Nên đặt SQLite trên đĩa Linux. Mỗi lần khởi động lại dùng đúng tệp SQLite của nhóm trước đó. G03 và M11 phải trỏ cùng tệp. Dùng thư mục gốc dự án trong PowerShell.

## Phát lại đủ mạng cảm biến

Với luồng mô phỏng hữu hạn, [prepare_m14_grid.py](../tests/prepare_m14_grid.py) lưu giờ bắt đầu, giờ kết thúc và tập ID checkpoint vào SQLite của G03 và G04 trước khi M13 phát. Hai worker cần khởi động với phiên bản có bảng `m14_grid`. Mỗi luồng mới dùng tên riêng. Ví dụ trong GO-MO với tài khoản `gomo`, sau khi đã xuất danh sách ID cho G01, chạy từ gốc dự án.

```bash
PYTHONPATH=. /opt/gomo/kafka-python/bin/python -B tests/prepare_m14_grid.py "$stream" "$start" 180 "$ids"
```

`stream` đã gồm tiền tố `sim_`, `start` dùng giờ Madrid và `ids` là đường dẫn tệp JSON. G03 chốt từng phút khi nhận đủ ID. G04 chốt từng nhóm 15 phút đầy đủ. Nếu một partition đến chậm, cả hai giữ lại mốc thiếu và các mốc sau. Cách này chốt được phút cuối mà không cần gửi thêm một phút giả. Luồng chưa đăng ký tiếp tục dùng cách tính mốc theo thời gian sự kiện và khoảng chờ đã cấu hình.

## Chạy thử một cửa sổ hoàn chỉnh

Các lệnh này gửi vào topic thật. Dùng tên luồng mới khi muốn tách dữ liệu demo. Dừng worker thường trực của cùng nhóm trước khi chạy `--once`.

```powershell
wsl -d GO-MO -u gomo -- bash M13/run.sh simulate --stream demo14 --start 2022-01-01T10:00 --minutes 15
wsl -d GO-MO -u gomo -- bash M14/run.sh G02 --db /var/lib/gomo/m14/clean.sqlite --once
wsl -d GO-MO -u gomo -- bash M14/run.sh G03 --db /var/lib/gomo/m16/dashboard.sqlite --once --stream sim_demo14 --through 2022-01-01T10:15
wsl -d GO-MO -u gomo -- bash M14/run.sh G04 --db /var/lib/gomo/m14/aggregation.sqlite --once --stream sim_demo14 --through 2022-01-01T10:15
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
```

Mở [M11](http://127.0.0.1:8767/) và chọn `sim_demo14`, ID `1001`. Với nguồn 15 phút, chỉ chạy G02 và G04 để có dữ liệu cho G05. Trong chế độ liên tục chạy từng nhóm ở cửa sổ riêng, bỏ `--once`, `--stream` và `--through`.

## Thời điểm chốt

- Mỗi lượt đọc ghi nhận offset cuối của ba partition. G03 và G04 chờ đọc tới các offset đó trước khi xét chốt. Mỗi luồng có mốc tiến độ riêng theo thời điểm đo lớn nhất đã thấy. Thời gian lưu theo UTC, hiển thị theo Madrid. `--live-clock` cho phép dùng thêm thời gian máy cho luồng `sensor_*` đang đo trực tiếp. Không bật tùy chọn này khi phát lại dữ liệu cũ.
- Chốt khi tiến độ đạt cuối khoảng cộng `--grace` phút. Mặc định 0, có thể tăng để nhận dữ liệu muộn. Nhãn 10:14 vẫn chưa chứng minh đã qua 10:15. Khi hết dữ liệu phát lại, dùng `--once --stream <tên đầy đủ> --through <thời điểm>` cho G03 và G04. Ví dụ với `--grace 2` cần tiến tới 10:17 để chốt W2 nhãn 10:00. Chỉ khai báo tiến độ khi đã phát xong và G02 đã chuyển đủ Clean. `--stream` chọn luồng được bổ sung mốc tiến độ, các luồng khác vẫn được đọc bình thường.
- Bản mới sau khi đã chốt được ghi vào `gomo.dlq` với lý do `late_after_close`. Không ghi đè cửa sổ đã công bố. Một khoảng hoàn toàn không có sự kiện sẽ không tự sinh số đo. Mỗi luồng dùng một độ phân giải.

## G02 · Raw → Clean

[clean.py](clean.py) kiểm tra schema M13 v1, khóa Kafka, ID nguyên không âm trong miền INT, SHA-256, lưới thời gian, múi giờ, đơn vị và cờ. Có thể truyền `--sensor-ids` là tệp JSON dạng `[1001,1002]` cho G02 để giới hạn ID và cho G03 để tính số cảm biến vắng. Mặc định không giới hạn theo checkpoint vì cảm biến ngoài mô hình vẫn có thể dùng cho thống kê.

Khóa là `(stream_id, sensor_id, event_time UTC, interval_min)`. Lượt đầu giữ quyền ghi. Cùng khóa và cùng `event_id` được bỏ qua. Khác nội dung được cách ly cùng bản gốc, lý do và vị trí Kafka. Mỗi bản Clean giữ `event_id` của nguồn, `clean_version=1`, `input_units`, ba giá trị đã lọc và `quality` theo từng chỉ số với `missing` và `reasons`.

Lưu lượng và độ chiếm dụng 0 hợp lệ. Độ chiếm dụng phải từ 0 đến 100. Tốc độ 0 được coi là chưa biết theo M11. Cờ N và bit nội suy 0 cho phép quan sát. Cờ E, S, thiếu cờ hoặc bit nội suy 1 làm mất hiệu lực chỉ số tương ứng. Giá trị bị loại là null. Nguồn đếm khai báo `units.traffic_intensity="vehicles"` và `observation_seconds` nguyên dương trong khoảng đo, mặc định bằng độ dài khoảng. Lưu lượng bằng số xe × 3.600 chia số giây quan sát.

## G03 · W1 và M11

Mỗi phút đã chốt dùng giao dịch `apply_minute` của M11. SQLite lưu mẫu theo luồng, ID và phút. API `/api/status` tính `observed.sensor.windows` cho 5, 15, 30 và 60 phút kết thúc tại phút mới nhất. Mỗi cửa sổ trả số mẫu kỳ vọng, thực nhận, tổng, trung bình và số hợp lệ từng chỉ số. Ví dụ 10:05 dùng 10:01–10:05 cho cửa sổ 5 phút. Nguồn 15 phút không tham gia W1.

M11 giữ toàn bộ lượt dự báo để đối chiếu. `forecast.upcoming` chỉ chứa đích có thời điểm lớn hơn hiện tại. `forecast_origin` là mốc chốt theo Madrid, `target_time` là mốc đích có múi giờ, `published_at` là lúc M11 công bố. Chọn **Xem cả mốc đã qua** để xem dự báo lịch sử.

## G04 · W2 → gomo.traffic.15m

[windows.py](windows.py) lấy trung bình các mẫu hợp lệ từng chỉ số rồi làm tròn nửa lên như M02. W2 dùng nhãn đầu khoảng và loại trừ biên phải. Nguồn 15 phút giữ nguyên mốc và số đo đã làm sạch. Khóa Kafka là ID cảm biến. Bản ghi có `event_time`, `window_end`, `source_interval_min`, `interval_min=15`, `expected`, `received`, `valid`, `coverage`, đơn vị và định danh nội dung. Độ phủ bằng số hợp lệ chia số kỳ vọng. `--coverage` từ 0 đến 1, mặc định 0. Trả null khi không có mẫu hợp lệ hoặc dưới ngưỡng. Ghép 12 mốc toàn mạng W3 thuộc M15.

G04 gắn `sensor_metadata_version` vào đầu ra cho [G05](../M15/README.md). Mặc định dùng bản M03 của snapshot `sqoop_daa556f2647ede7977bd2b0c` đã kiểm tra trên GO-MO. Khi đổi danh mục, truyền `--metadata-version <sha256>` cho G04 và dùng tên luồng mới từ M13.

## Khôi phục và kiểm thử

[worker.py](worker.py) ghi vị trí đọc và dữ liệu chờ xuống SQLite trước khi xác nhận Kafka. Khi mở lại, worker gửi tiếp đầu ra đang chờ và tiếp tục xét chốt từ trạng thái đã lưu. Nếu dừng giữa xác nhận gửi và xóa bản chờ thì Kafka có thể nhận lại cùng ID. G03 và G04 kiểm tra trùng. G05 kiểm tra trùng khi tiếp nhận W2. Không xóa SQLite khi giữ nguyên offset Kafka. Chưa có chính sách tự dọn lịch sử hay chuyển trạng thái giữa nhiều máy.

```powershell
wsl -d GO-MO -u gomo -- env PYTHONPATH=.:tests /opt/gomo/kafka-python/bin/python -B -m unittest -v test_m14
wsl -d GO-MO -u gomo -- env PYTHONPATH=. /opt/gomo/kafka-python/bin/python -B tests/check_m14.py
```

[Kiểm thử Kafka](../tests/check_m14.py) dùng topic và nhóm tạm. Ngày 12/12/2026 đã kiểm tra 66.585 số đo phút, 200 bản gửi lại, một xung đột và một mẫu lịch sử 15 phút. Clean có 66.586 bản. W1 chỉ nhận 66.585 bản phút. W2 có 4.439 ID mô phỏng và một bản lịch sử. Kết quả trên GO-MO (`tests/runtime/m14/m14-d005c977755f/acceptance.json`) · Kiểm thử hồi quy (`tests/runtime/m14/unit.log`).
