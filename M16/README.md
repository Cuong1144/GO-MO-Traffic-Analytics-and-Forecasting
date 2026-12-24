# M16 · Lưu nguồn và phục vụ dự báo Kafka

> V2 tách G01 lưu Raw và G08 cấp dữ liệu Batch. Bước chuyển lô qua Flume thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Ba worker độc lập dùng [M12](../M12/README.md). Chạy mỗi lệnh dưới đây trong một cửa sổ PowerShell từ gốc dự án. Dùng Python CPU của M00, PyArrow của [M07.14](../M07/README.md) và thư viện Kafka của M12. Mỗi nhóm có một worker trên WSL2. Thêm `--once` để thoát sau lần đọc trống 3 giây khi đã nhận phân công partition.

```powershell
wsl -d GO-MO -u gomo -- bash M16/run.sh G01 --db /var/lib/gomo/m16/raw.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G06 --db /var/lib/gomo/m16/dashboard.sqlite
wsl -d GO-MO -u gomo -- bash M16/run.sh G07 --db /var/lib/gomo/m16/archive.sqlite
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
```

[Dashboard M11](http://127.0.0.1:8767/) đọc cùng SQLite với G06. Bỏ `--read-only` nếu muốn M11 đồng thời theo dõi các marker HDFS. G06 và G07 dùng mặc định `model_du_bao/best_model.pt`. Truyền `--checkpoint` cho cả hai nếu mô hình thay đổi.

## G01 · Lưu và chuyển lô

[raw.py](raw.py) lưu giá trị Kafka v1 của M13 nguyên byte, mỗi dòng một sự kiện, dưới `/gomo/stream/raw/stream=<stream_id>/year=YYYY/month=MM/day=DD/hour=HH/` theo giờ Madrid. Mỗi tệp mang số partition và khoảng offset, có tệp phụ ghi danh sách offset và SHA-256. Dữ liệu gốc vẫn giữ sự kiện gửi lại. Có thể đổi vùng lưu bằng `--raw-root` khi tạo worker mới.

[Lệnh chung](../M00/stack.ps1) dùng [g01.json](../M00/g01.json) để truyền `--flume-stream sim_g01_20261213`, [12 ID đầu của checkpoint](../M00/g01-sensors.json) qua `--sensor-ids` và `--snapshot sqoop_daa556f2647ede7977bd2b0c` trùng M07. Đây là cấu hình thử. Chỉ luồng này chuyển qua Flume. Các luồng khác vẫn được lưu nguồn. Để đổi nguồn, đặt ID đầy đủ sau khi M13 thêm tiền tố, trỏ tới tệp ID mới, kiểm tra snapshot khớp Coordinator và chạy lại `.\M00\stack.ps1 start`. Khi tham số thay đổi, lệnh này khởi động lại riêng G01. Nếu chỉ sửa nội dung tệp ID tại chỗ, cần dừng và mở lại worker để đọc lại tệp.

Khi chạy riêng, G01 chỉ lưu nguồn nếu bỏ cả hai tham số luồng và tệp ID. Không chạy thêm worker riêng khi lệnh chung đang quản lý G01. Ví dụ với một luồng khác đã chuẩn bị tệp ID trên máy.

```powershell
wsl -d GO-MO -u gomo -- bash M16/run.sh G01 --db /var/lib/gomo/m16/raw.sqlite --flume-stream sim_demo --sensor-ids /var/lib/gomo/demo-ids.json
```

- Một giờ phải đủ đúng tập ID, một độ phân giải và đủ 60 mốc phút hoặc 4 mốc 15 phút cho từng ID. Không tự suy ra số cảm biến từ lô đầu. Bản trùng ID sự kiện được tính một lần. Thiếu mốc, xung đột, dư ID hoặc giờ Madrid mơ hồ thì giữ nguồn và chưa chuyển lô.
- W2 lấy trung bình riêng cho từng chỉ số qua [quy tắc M11](../M11/inputs.py), làm tròn nửa lên như M02, để trống nếu không có mẫu hợp lệ. Nhãn là đầu khoảng. Lưu lượng M13 đã tính theo xe/giờ. Dữ liệu 15 phút đi thẳng với số đo và cờ gốc. `_W2.json` ghi số mẫu kỳ vọng và số hợp lệ theo ID, bốn khoảng, thứ tự lưu lượng, độ chiếm dụng, tốc độ.
- Trước khi chuyển, G01 kiểm tra metadata M03 và tệp Sensors của snapshot. Dưới khóa `m02.lock`, M02 kiểm tra luồng, giờ và SHA-256 theo `--g01-receipt`, rồi lưu nội dung `_W2.json` vào tệp ẩn `_G01_OWNER` tại phân vùng Raw. M02 từ chối nhận phân vùng đã có tệp dữ liệu của nguồn khác, kể cả khi CSV giống nhau. Sau khi đã có chủ, M02 từ chối đường nạp trực tiếp hoặc biên nhận khác. Lần chạy lại cùng biên nhận có thể tiếp tục bước còn thiếu. Sau xác minh Hive, M02 công bố `_READY` theo UTC. G01 ghi `_M02_READY` khi M02 thành công.

### Nghiệm thu ngày 13/12/2026 trên GO-MO

Chọn giờ 10:00 Madrid ngày 04/01/2022, ngoài phạm vi lịch thường trực. Coordinator lịch sử `0000000-261213130349346-oozie-gomo-C` có một tick lúc 10:00 UTC, chờ giờ đóng 09:00 UTC. Khi mới có 59 phút (`tests/runtime/g01_20261213/partial.json`), G01 đã lưu 708 sự kiện, chưa có Raw hay dấu hoàn tất, tick ở `WAITING`. Thêm 12 sự kiện phút 10:59, Flume chuyển một lô (`tests/runtime/g01_20261213/worker.log`). Hive (`tests/runtime/g01_20261213/hive-verified.tsv`) đếm 12 ID khác nhau tại mỗi mốc 10:00, 10:15, 10:30 và 10:45.

Dấu UTC (`tests/runtime/g01_20261213/_READY`) tự kích hoạt workflow `0000001-261213130349346-oozie-gomo-W`. Cửa sổ của M07 (`tests/runtime/g01_20261213/window.json`) khớp giờ, snapshot và metadata của biên nhận G01 (`tests/runtime/g01_20261213/_M02_READY`). Phạm vi nghiệm thu kết thúc khi M07 nhận đúng giờ tại `prepare-window`.

Gửi lại hai phần 59 phút và 1 phút, G01 lưu 1.440 bản tin với 720 ID sự kiện khác nhau. Đối chiếu (`tests/runtime/g01_20261213/acceptance.json`) xác nhận chỉ có một lượt bàn giao, ID tệp Raw và hai dấu giữ nguyên. Chạy lại M02 (`tests/runtime/g01_20261213/m02-retry.log`) dùng lại tệp đã có. Nạp CSV trực tiếp (`tests/runtime/g01_20261213/manual-rejected.log`) bị từ chối. Kiểm thử M16 và M17 (`tests/runtime/g01_20261213/unit.log`) bao gồm trường hợp cùng CSV nhưng khác luồng.

Kiểm tra lại [đường bàn giao thật](../tests/check_g01_handoff.py) trong WSL với tài khoản `gomo` từ gốc dự án. Lệnh chỉ đọc trên cụm và lưu bằng chứng cục bộ.

```bash
source M00/env.sh
PYTHONPATH=. python3 -B tests/check_g01_handoff.py 0000001-261213130349346-oozie-gomo-W --evidence tests/runtime/g01_recheck
```

## G06 và G07 · Hợp đồng cho M15

[protocol.messages](protocol.py) chuyển một bảng theo [M10.arrow_table](../M10/batch.py) thành manifest và các phần. M15 chưa triển khai. Ví dụ gọi với bảng xếp theo chân trời tăng dần rồi theo thứ tự cảm biến của checkpoint.

```python
from M09.common import encoded
from M16.protocol import messages

for item in messages(table, stream_id=stream_id, window_version=window_sha256,
                     checkpoint_sha256=predictor.version, origin=origin_madrid,
                     as_of=available_utc, sensors_with_history=sensors_with_history,
                     observed_sensor_slots=observed_sensor_slots):
    writer.produce("gomo.forecast", key=item["forecast_id"], value=encoded(item),
                   on_delivery=on_delivery)
```

`origin` là datetime giờ Madrid trên lưới 15 phút, không kèm offset theo M10. `as_of` có múi giờ. `window_version` là SHA-256 của phiên bản cửa sổ W3. M15 cần kiểm tra phản hồi gửi và chờ `flush` trước khi xác nhận đầu vào.

Mỗi thông điệp có `schema_version=2`, `kind`, `forecast_id`, `part_count`. Manifest chứa `identity` gồm luồng, cửa sổ, mô hình, checkpoint, độ phủ, mốc chốt, số dòng và danh sách checksum theo thứ tự. Mỗi phần có `part_index` từ 0, `checksum` và `rows` gồm các bộ `[sensor_id, horizon_min, flow, occupancy]`. SHA-256 được tính trên `M09.common.encoded` của các dòng cho từng phần và của identity cho cả lượt. Giữ nguyên cách chia và metadata khi gửi lại. Mặc định 2.000 dòng mỗi phần.

- [G06 và G07](forecast.py) lưu các phần vào SQLite riêng theo nhóm. Phần đến đảo thứ tự hoặc lặp y hệt được chấp nhận. Sai checksum, trùng chỉ mục khác nội dung, sai trục ID, chân trời hay miền giá trị sẽ dừng worker để kiểm tra. Dùng lại cùng tệp SQLite khi khởi động lại. Worker xử lý các lượt đủ phần còn tồn trước khi đọc tiếp.
- G06 gọi `apply_forecast` trong M11 để ghi điểm, thống kê mạng và lượt phát hành trong cùng giao dịch. `/api/status` trả tối đa 20 lượt đang chờ trong `forecast_pending`. Dashboard giữ lượt hoàn chỉnh gần nhất, hiển thị số phần nhận được và báo thiếu manifest.
- G07 ghi ORC Snappy và manifest v2, đọc đối chiếu, đăng ký và xác minh vị trí phân vùng `gomo_forecast.traffic_predictions`, cuối cùng ghi `/gomo/forecast/forecast_id=<id>/_FORECAST_READY`. Dùng cặp `--forecast-root` và `--database` riêng khi thử nghiệm. Bộ đọc M10/M11 nhận cả v1 và v2. M11 chống công bố trùng bằng `forecast_id`.

## Vận hành và giới hạn

Offset chỉ được xác nhận sau khi ghi trạng thái bền vững và xử lý các lượt đủ dữ liệu. Nếu dừng giữa chừng, worker đọc lại và kiểm tra theo partition, offset hoặc mã lượt. Không thay tệp SQLite rỗng cho worker đã có offset. G01 giữ nhật ký cục bộ để có thể chốt giờ sau khi khởi động lại. Lượt dự báo đã công bố chỉ giữ hash của từng phần trong vùng tạm. Hiện chưa có chính sách dọn nhật ký G01 hoặc phần chờ quá hạn. Cần theo dõi dung lượng đĩa khi chạy dài ngày. Chưa hỗ trợ chuyển trạng thái sang nhiều máy.

## Nghiệm thu

[Kiểm thử Kafka](../tests/check_m16.py) nhận đường dẫn marker M10 v1, tạo topic và nhóm tạm, chia lại bảng thật thành 27 phần. Kiểm thử xác minh G06 chờ 26/27, mở lại worker và nhận phần cuối, đối chiếu ORC G07 với bảng gốc rồi đọc Hive. [Kiểm thử Flume](../tests/check_m16_flume.py) dùng lại thư mục kết quả để chạy M02 và M04 với HDFS và database riêng, thay tín hiệu kích hoạt M07 bằng kiểm tra lời gọi. [Kiểm thử cục bộ](../tests/test_m16.py) bao gồm lỗi SQLite, lỗi Hive, dòng trùng, thiếu, xung đột và nguồn 15 phút.

Ngày 12/12/2026, hai cảm biến × 60 phút tạo 8 dòng qua Flume và Hive. G06 và G07 cùng nhận 53.268 dòng, gồm 4.439 ID tại mỗi chân trời. Kết quả trên máy GO-MO (`tests/runtime/m16/m16_251441be665b/acceptance.json`) · Đối chiếu Hive (`tests/runtime/m16/m16_251441be665b/hive-by-horizon.tsv`) · Nhật ký Flume (`tests/runtime/m16/flume.log`).
