# Kiểm thử giả lập 100 cảm biến gửi mỗi phút

`M02/simulate.sh` tạo 100 cảm biến ID 800001–800100 và gửi 100 phép đo trong mỗi lô phút. HDFS giữ các lô phút tại `/gomo/simulation/<mã_lượt>/minute/`. Từng nhóm đủ 15 mẫu của một cảm biến được lấy trung bình thành một dòng theo schema GO-MO. Các dòng này đi qua M02/Flume và được công bố ở vùng Raw. Chạy thử dùng ngày giả lập trong năm 2025 để phân biệt với dữ liệu GO-MO 2022–2024. Chọn một giờ chưa có dữ liệu khi chạy lượt mới.

Trình phát mặc định lấy mẫu mỗi 60 giây trong 60 phút. Một lượt ngắn có thể công bố giờ chưa đủ bốn quý, miễn mỗi quý được ghi có đủ 15 mẫu theo cảm biến. Tuỳ chọn `--warmup` nạp trước một số phút đầu để rút ngắn bài kiểm thử. Các lô nạp trước và lô phát theo nhịp thật có nhãn riêng trong log. Ở lượt từ một giờ trở lên, Flume công bố từng giờ đã đủ trong lúc trình phát tiếp tục gửi lô phút.

Chạy từ PowerShell tại thư mục dự án. Ví dụ sau kiểm thử 15 phút dữ liệu, gồm 12 phút nạp trước và 3 lô live theo nhịp một phút.

```powershell
wsl -d GO-MO -u gomo -- bash M02/simulate.sh --start 2025-01-15T00:00 --minutes 15 --warmup 12 --output tests/runtime/sim_100_sensors
wsl -d GO-MO -u root -- bash M03/run.sh --csv tests/runtime/sim_100_sensors/sensors.csv
wsl -d GO-MO -u gomo -- bash -lc 'source M00/env.sh; PYTHONPATH=. python3 -B tests/check_sensor_simulation.py --start 2025-01-15T00:00 --minutes 15 --output tests/runtime/sim_100_sensors'
```

Trình kiểm tra xác minh mỗi phút chứa đầy đủ 100 ID, rồi gửi một tick Coordinator lịch sử cho đúng cửa sổ đã công bố. Tick chạy M05, Fork hai nhánh, Join và M08. Công thức tính thời gian chồng lấp lấy thời điểm kết thúc sớm nhất trừ thời điểm bắt đầu muộn nhất của hai action Hive/Pig. Giá trị dương xác nhận hai nhánh có thời gian thực thi chồng nhau ở cấp action Oozie. Bài thử cũng xác nhận Join chỉ chuyển sang M08 sau khi hai nhánh hoàn thành.

## Kết quả đo

Lượt chạy hết pipeline đưa 1.500 phép đo phút vào HDFS và công bố 100 dòng tổng hợp của một khung 15 phút qua Flume. Snapshot Sqoop có 100 ID. Lượt đo nhịp riêng ghi ba thời điểm gửi theo giờ Việt Nam là 23:42:27,815, 23:43:27,816 và 23:44:27,816. Mỗi lô có 100 dòng và được ghi xong lên HDFS sau 2,73–3,55 giây. [Nhật ký phát lô](runtime/sim_100_cadence.log).

| Mốc 07/12/2026, giờ Việt Nam | Hive | Pig |
|---|---|---|
| Action Oozie bắt đầu | 23:44:17 | 23:44:17 |
| Action Oozie kết thúc | 23:44:53 | 23:45:18 |
| ApplicationMaster của Tez được chạy | 23:44:26,425 | 23:45:02,071 |
| Phiên Tez kết thúc | 23:45:00,502 | 23:45:23,310 |

Oozie Fork khởi chạy hai action đồng thời và chúng chồng nhau 36 giây. Pig đã nộp ứng dụng Tez lúc 23:44:31,458, rồi chờ khoảng 30,6 giây đến lúc ApplicationMaster được chạy. DAG Pig được gửi lúc 23:45:08,199, sau khi phiên Tez Hive đã kết thúc. Vì vậy, trong lượt này hai nhánh song song ở cấp điều phối và thực thi tính toán Tez nối tiếp. [Trạng thái action Oozie](runtime/sim_100_sensors/actions.json) · [Phiên Tez trên YARN](runtime/sim_100_sensors/tez-apps.json) · [Nhật ký DAG Pig](runtime/sim_100_sensors/pig-launcher.log).

Join mở lúc 23:45:18 sau khi Pig báo `OK`. M08 đối chiếu 100 dòng Clean và công bố đủ 10 đầu ra. Workflow `0000016-261207194249256-oozie-gomo-W` kết thúc `SUCCEEDED`. Hai lượt phát thử đều đã kết thúc sau khi gửi đủ lô. [Nhật ký chạy toàn pipeline](runtime/sim_100_sensors/workflow.log).
