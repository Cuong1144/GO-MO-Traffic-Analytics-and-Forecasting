# M16 · Lưu nguồn và phục vụ dự báo Kafka

> V2 tách G01 lưu Raw và G08 cấp dữ liệu Batch. Bước chuyển lô qua Flume thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

## Trách nhiệm của từng nhóm

- **G01** lưu nguyên bản sự kiện Kafka bằng [raw.py](raw.py). V1 chỉ bàn giao giờ đủ ID và đủ 60 mốc phút hoặc 4 mốc 15 phút.
- **G06** ghép các phần của một dự báo vào SQLite cho [M11](../M11/README.md).
- **G07** ghi ORC Snappy trên HDFS, đọc lại và xác minh phân vùng Hive. G06 và G07 dùng chung [giao thức](protocol.py) và [bộ ghép](forecast.py) với trạng thái riêng.

## Chạy trên V1

Ba worker độc lập dùng [M12](../M12/README.md). Chạy mỗi lệnh dưới đây trong một cửa sổ PowerShell từ gốc dự án. Dùng Python CPU của M00, PyArrow của [M07.14](../M07/README.md) và thư viện Kafka của M12. Mỗi nhóm có một worker trên WSL2. Thêm `--once` để thoát sau lần đọc trống 3 giây khi đã nhận phân công partition.

```powershell
wsl -d GO-MO -u gomo -- bash M16/run.sh G01 --db /var/lib/gomo/m16/raw.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G06 --db /var/lib/gomo/m16/dashboard.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G07 --db /var/lib/gomo/m16/archive.sqlite
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
```

[Dashboard M11](http://127.0.0.1:8767/) đọc cùng SQLite với G06. Bỏ `--read-only` nếu muốn M11 đồng thời theo dõi các marker HDFS. G06 và G07 dùng mặc định `model_du_bao/best_model.pt`. Truyền `--checkpoint` cho cả hai nếu mô hình thay đổi.

## Bàn giao cho Flume

[Lệnh chung](../M00/stack.ps1) dùng [g01.json](../M00/g01.json) để truyền `--flume-stream sim_g01_20261213`, [12 ID đầu của checkpoint](../M00/g01-sensors.json) qua `--sensor-ids` và `--snapshot sqoop_daa556f2647ede7977bd2b0c` trùng M07. Đây là cấu hình thử. Chỉ luồng này chuyển qua Flume. Các luồng khác vẫn được lưu nguồn. Để đổi nguồn, đặt ID đầy đủ sau khi M13 thêm tiền tố, trỏ tới tệp ID mới, kiểm tra snapshot khớp Coordinator và chạy lại `.\M00\stack.ps1 start`. Khi tham số thay đổi, lệnh này khởi động lại riêng G01. Nếu chỉ sửa nội dung tệp ID tại chỗ, cần dừng và mở lại worker để đọc lại tệp.

Khi chạy riêng, G01 chỉ lưu nguồn nếu bỏ cả hai tham số luồng và tệp ID. Không chạy thêm worker riêng khi lệnh chung đang quản lý G01. Ví dụ với một luồng khác đã chuẩn bị tệp ID trên máy.

```powershell
wsl -d GO-MO -u gomo -- bash M16/run.sh G01 --db /var/lib/gomo/m16/raw.sqlite --flume-stream sim_demo --sensor-ids /var/lib/gomo/demo-ids.json
```

- Một giờ phải đủ đúng tập ID, một độ phân giải và đủ 60 mốc phút hoặc 4 mốc 15 phút cho từng ID. Không tự suy ra số cảm biến từ lô đầu. Bản trùng ID sự kiện được tính một lần. Thiếu mốc, xung đột, dư ID hoặc giờ Madrid mơ hồ thì giữ nguồn và chưa chuyển lô.
- W2 lấy trung bình riêng cho từng chỉ số qua [quy tắc M11](../M11/inputs.py), làm tròn nửa lên như M02, để trống nếu không có mẫu hợp lệ. Nhãn là đầu khoảng. Lưu lượng M13 đã tính theo xe/giờ. Dữ liệu 15 phút đi thẳng với số đo và cờ gốc. `_W2.json` ghi số mẫu kỳ vọng và số hợp lệ theo ID, bốn khoảng, thứ tự lưu lượng, độ chiếm dụng, tốc độ.
- Trước khi chuyển, G01 kiểm tra metadata M03 và tệp Sensors của snapshot. Dưới khóa `m02.lock`, M02 kiểm tra luồng, giờ và SHA-256 theo `--g01-receipt`, rồi lưu nội dung `_W2.json` vào tệp ẩn `_G01_OWNER` tại phân vùng Raw. M02 từ chối nhận phân vùng đã có tệp dữ liệu của nguồn khác, kể cả khi CSV giống nhau. Sau khi đã có chủ, M02 từ chối đường nạp trực tiếp hoặc biên nhận khác. Lần chạy lại cùng biên nhận có thể tiếp tục bước còn thiếu. Sau xác minh Hive, M02 công bố `_READY` theo UTC. G01 ghi `_M02_READY` khi M02 thành công.

## Khi dự báo đến sai thứ tự

Mỗi thông điệp có `schema_version=2`, `kind`, `forecast_id`, `part_count`. Manifest chứa `identity` gồm luồng, cửa sổ, mô hình, checkpoint, độ phủ, mốc chốt, số dòng và danh sách checksum theo thứ tự. Mỗi phần có `part_index` từ 0, `checksum` và `rows` gồm các bộ `[sensor_id, horizon_min, flow, occupancy]`. SHA-256 được tính trên `M09.common.encoded` của các dòng cho từng phần và của identity cho cả lượt. Giữ nguyên cách chia và metadata khi gửi lại. Mặc định 2.000 dòng mỗi phần.

- [G06 và G07](forecast.py) lưu các phần vào SQLite riêng theo nhóm. Phần đến đảo thứ tự hoặc lặp y hệt được chấp nhận. Sai checksum, trùng chỉ mục khác nội dung, sai trục ID, chân trời hay miền giá trị sẽ dừng worker để kiểm tra. Dùng lại cùng tệp SQLite khi khởi động lại. Worker xử lý các lượt đủ phần còn tồn trước khi đọc tiếp.
- G06 gọi `apply_forecast` trong M11 để ghi điểm, thống kê mạng và lượt phát hành trong cùng giao dịch. `/api/status` trả tối đa 20 lượt đang chờ trong `forecast_pending`. Dashboard giữ lượt hoàn chỉnh gần nhất, hiển thị số phần nhận được và báo thiếu manifest.
- G07 ghi ORC Snappy và manifest v2, đọc đối chiếu, đăng ký và xác minh vị trí phân vùng `gomo_forecast.traffic_predictions`, cuối cùng ghi `/gomo/forecast/forecast_id=<id>/_FORECAST_READY`. Dùng cặp `--forecast-root` và `--database` riêng khi thử nghiệm. Bộ đọc M10/M11 nhận cả v1 và v2. M11 chống công bố trùng bằng `forecast_id`.

[Kiểm tra lưu trữ](../tests/check_m16.py) · [Kiểm tra chuyển lô](../tests/check_g01_handoff.py)
