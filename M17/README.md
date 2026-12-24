# M17 · Giám sát và phục hồi

> V2 giám sát G01–G08, tương ứng 24 vị trí Kafka. Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

## Theo dõi trên GO-MO

Chạy từ gốc dự án trong PowerShell. M17 lấy mẫu mỗi 10 giây. M11 có thể đang chạy sẵn, đọc tệp mới ở lần làm mới tiếp theo.

~~~powershell
wsl -d GO-MO -u gomo -- bash M17/run.sh watch --out /var/lib/gomo/m17/status.json
wsl -d GO-MO -u gomo -- bash M11/run.sh --read-only --db /var/lib/gomo/m16/dashboard.sqlite --port 8767
~~~

Mở [dashboard](http://127.0.0.1:8767/) hoặc [API](http://127.0.0.1:8767/api/status). Bảng M17 nằm cuối trang. Đổi tệp bằng `--monitor` của M11. M17 ghi tệp tạm rồi đổi tên. Bản giám sát cũ hơn ba chu kỳ hoặc tối thiểu 30 giây có cờ `stale`. Khi Kafka lỗi, xem `alerts` và thời điểm cập nhật. M11 vẫn phục vụ các giao dịch đã hoàn tất.

Dùng `bash M17/run.sh watch --once` trong WSL để in một mẫu JSON. Có thể đổi chu kỳ bằng `--interval 15`. Các tệp mặc định nằm dưới `/var/lib/gomo` theo cấu hình trong [M14](../M14/README.md), [M15](../M15/README.md) và [M16](../M16/README.md).

| Nhóm | SQLite |
|---|---|
| G01 | `m16/raw.sqlite` |
| G02 | `m14/clean.sqlite` |
| G03, G05, G06 | `m16/dashboard.sqlite` |
| G04 | `m14/aggregation.sqlite` |
| G07 | `m16/archive.sqlite` |

Nếu dùng đường dẫn riêng, lặp `--db` cho từng tệp khác nhau để thay danh sách trên. M17 chỉ mở SQLite ở chế độ đọc. `unavailable` liệt kê tệp chưa có, chưa nâng cấp hoặc chưa thể đọc. Chạy worker với mã mới để khởi tạo bảng M17. Tệp chưa có số đo không tương đương độ trễ bằng 0.

## Đọc chỉ số

- `partitions` gồm 7 nhóm × 3 partition. `begin` và `end` là hai biên Kafka. `committed` là offset kế tiếp nhóm đã xác nhận. `local_next` là vị trí bền vững ghi nhận từ khi bật M17. `lag` là số offset còn đọc được từ vị trí nhóm tới biên cuối. Với topic có khoảng trống offset, số này là ước lượng.
- `event_age_ms` đo tuổi số đo gần nhất. `ingest_latency_ms` tính từ lúc M13 phát bản có `ingested_at` đến khi worker tiếp nhận. `error_rate` là tỷ lệ bản bị cách ly trong số bản đã xử lý từ khi bật M17, tính một lần theo offset. `late` thuộc tập lỗi này. Lỗi làm dừng worker nằm riêng ở `faults`. Bản đo thiếu từng chỉ số được phản ánh qua độ phủ.
- `windows` giữ mẫu của 100 cửa sổ hoạt động gần nhất mỗi nhánh. `wait_ms` từ mẫu đầu vào đầu tiên worker nhận đến khi chốt hoặc thời điểm lấy mẫu nếu đang chờ. W2 báo trung bình tỷ lệ mẫu lưu lượng hợp lệ trên các ID đã gửi. W3 báo tỷ lệ cặp lưu lượng và chiếm dụng hợp lệ trên toàn lưới. `inference_ms` chỉ đo lời gọi M10 bằng đồng hồ đơn điệu.
- `latency_ms` của G03 tính từ lần phát đầu tiên trong phút đến lúc M11 công bố. Với W3, G06 và G07, M17 ghép theo luồng và nhãn UTC, lấy thời điểm M13 phát mẫu đầu tiên trong W2 ở mốc dự báo. G06 kết thúc tại thời điểm công bố SQLite. G07 kết thúc sau khi xác minh ORC, Hive và marker. Thiếu dữ liệu G04 thì bỏ trống độ trễ từ nguồn. Thời gian đo lịch sử chỉ dùng cho tuổi sự kiện và khóa ghép.
- `raw_hdfs` ghi độ trễ từ lần phát sớm nhất trong từng tệp đến lúc G01 xác minh cả tệp và danh sách offset. `work_ms` đo riêng thao tác ghi và kiểm tra. `sinks` có `work_ms` riêng cho giao dịch G06 và toàn bộ bước lưu, đăng ký, xác minh G07. Mẫu giám sát giữa các DB và Kafka có thể lệch thời điểm.

### Cảnh báo thời hạn lưu

M17 lấy cấu hình thật của topic và đọc trực tiếp timestamp Kafka ở đầu phần chưa đọc bằng consumer gán partition thủ công, tắt commit. M12 dùng LogAppendTime. Mặc định `--warn 0.8` cảnh báo khi chạm 80% giới hạn thời gian (`retention_time`) hoặc dung lượng (`retention_size`). Ước lượng dung lượng trên WSL bao gồm toàn bộ segment chứa bản chưa đọc đầu tiên, có thể báo sớm. `unknown_age` hoặc `unknown_size` báo thiếu dữ liệu kiểm tra.

Khi có cảnh báo, kiểm tra dung lượng đĩa và khôi phục nhóm chậm trước khi Kafka xóa segment. `retention_gap` nghĩa là đầu log đã vượt vị trí Kafka, cần đối chiếu thêm `local_next`. `state_behind` hoặc `offset_ahead` báo trạng thái hoặc topic không khớp. Không tự đặt lại offset khi chưa xác minh.

## Khôi phục và đối chiếu

1. Dừng tiến trình cũ của nhóm. Giữ tệp SQLite và WAL cùng nhau. Khi sao lưu lúc chạy, dùng SQLite backup API. Dùng lại cùng đường dẫn, checkpoint, topic và cấu hình nguồn khi khởi động.
2. Các worker ghi dữ liệu chờ, ID và vị trí từng partition trước commit. G02–G05 gửi lại hàng đợi còn tồn. G01 hoàn tất tệp theo partition và khoảng offset. G06 và G07 ráp lại các phần đã lưu theo mã lượt, chỉ mục và checksum. Retry sau khi đã công bố giữ nguyên khóa M11 hoặc marker HDFS.
3. Nếu Kafka chưa xác nhận, worker bỏ qua các offset đã lưu và tiếp tục phần còn thiếu. Nếu dữ liệu cần đọc đã mất hoặc offset Kafka vượt trạng thái cục bộ, worker dừng thay vì bỏ qua khoảng thiếu. Khôi phục DB phù hợp hoặc tái dựng từ bản lưu ở môi trường tách biệt. Bản SQLite M16 cũ chưa lưu offset không đủ để xác nhận một nhóm đã tiến xa. Không ghép DB rỗng với offset cũ.
4. Khi có bản đến sau chốt, G03/G04/G05 giữ thông điệp trong `m17_late` và gửi DLQ. Dùng lệnh dưới đây trong WSL, chọn DB của nhóm sở hữu cửa sổ. So sánh với bản lưu nguồn và M08 trước khi quyết định hiệu chỉnh.

~~~bash
bash M17/run.sh late --db /var/lib/gomo/m14/aggregation.sqlite
bash M17/run.sh correct --db /var/lib/gomo/m14/aggregation.sqlite \
  --id "$LATE_ID" --previous "$ORIGINAL_VERSION" \
  --replacement correction.json --reason "Đã đối chiếu số đo đến muộn với lô giờ"
~~~

Tệp thay thế là JSON chứa `stream_id`, `event_time` có múi giờ đúng nhãn đầu cửa sổ và nội dung đã đối chiếu. Lần đầu dùng `original` từ lệnh `late`, các lần sau dùng mã SHA-256 phiên bản vừa tạo. Ghi lại cùng yêu cầu trả về cùng mã. Một phiên bản chỉ có một bản kế tiếp. Nhật ký hiệu chỉnh lưu riêng trong SQLite để kiểm toán, không tự sửa tổng M11, gửi lại Kafka hoặc ghi đè bản HDFS. Cần quản lý dung lượng nhật ký khi chạy lâu.

## Nghiệm thu

[Kiểm thử cụm](../tests/check_m17.py) dùng topic, nhóm, DB và đường dẫn HDFS/Hive riêng. Phép thử chủ động ngắt G02 sau ghi SQLite trước commit, khởi động lại, thêm một số đo muộn rồi cho G01/G07 đọc bù. Dùng ba ID mô phỏng và ngưỡng W3 0,0001 để thử vận chuyển, không dùng đánh giá chất lượng dự báo. Ngưỡng cảnh báo thời gian được hạ riêng ở lần lấy mẫu đầu để kích hoạt nhanh.

- [Khi ngắt G02](../tests/runtime/m17/m17_cd80c90b6d63/interrupted.json) có 540 offset chưa xác nhận. Sau phục hồi có đúng 540 bản Clean trước khi bổ sung bản muộn.
- [Khi phục vụ M11](../tests/runtime/m17/m17_cd80c90b6d63/serving.json) G06 đã công bố 53.268 dòng trong lúc hai nhánh lưu chưa chạy.
- [Khi hoàn tất](../tests/runtime/m17/m17_cd80c90b6d63/final.json) cả 21 vị trí có lag bằng 0. G01 lưu 541 sự kiện. G03 và G04 đều ghi nhận bản đến muộn. Các nhóm chạy tuần tự nên thời gian gồm cả lúc chờ khởi động worker.
- [Kiểm thử hồi quy](../tests/runtime/m17/unit.log) bao gồm thử lại HDFS, chặn khoảng mất dữ liệu, cảnh báo, phiên bản hiệu chỉnh và API M11.

~~~bash
source M00/env.sh
export PYTHONPATH=.:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages
/opt/gomo/recovery/current/bin/python -B -m unittest tests.test_m17
/opt/gomo/recovery/current/bin/python -B -m tests.check_m17
~~~
