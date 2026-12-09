# M11 · Thống kê giao thông trực tiếp

M11 theo dõi hai điểm công bố trên HDFS. Hai luồng được đọc riêng để một lượt tải ORC dự báo không giữ hàng lô phút. Dashboard dùng một giao dịch đọc SQLite và tự làm mới sau mỗi hai giây. Nhật ký ghi thời điểm M11 công bố từng phiên bản.

| Nguồn | Toàn mạng | Từng cảm biến |
|---|---|---|
| Lô phút của M02 | Số cảm biến gửi, vắng hoặc có bản ghi lỗi. Giá trị bình quân của lô và lũy kế trong ngày theo từng chỉ số. | Số đo gần nhất, lũy kế trong ngày, bình quân 15 phút gần nhất và chênh lệch lưu lượng giữa hai phút liền nhau có số đo hợp lệ. |
| Bản công bố M10 | Số cảm biến và giá trị trung bình, nhỏ nhất, lớn nhất theo từng mốc dự báo của lượt đang hiển thị. | Lưu lượng và độ chiếm dụng ở từng mốc dự báo. |

## Lô phút và trạng thái cộng dồn

M02 ghi CSV vào `<gốc>/<luồng>/minute/YYYYMMDDTHHMM.csv`. Sau khi HDFS xác nhận ghi xong tệp, M02 ghi JSON cùng tên vào `minute-ready/`. JSON có `schema_version=1`, `sample_time`, `received_utc`, `rows`, `sha256` và có thể mang `expected_sensor_ids`. M11 đếm cảm biến vắng nếu biết danh sách dự kiến. Luồng có thể cấu hình bằng `--minute-root`. Mốc thu nhận lưu theo UTC, ngày báo cáo tính theo Madrid. Với giờ Madrid xuất hiện hai lần, nguồn ghi offset vào cả thời điểm đo và đuôi tên tệp, ví dụ `YYYYMMDDTHHMM+0100.csv`.

M11 đối chiếu checksum và thời điểm của từng dòng. Nếu có danh sách dự kiến, M11 cũng kiểm tra ID cảm biến. Với các chỉ số lấy từ quan sát gốc, M11 giữ số 0 hợp lệ của lưu lượng và độ chiếm dụng, nhận tốc độ dương và xét cờ chất lượng cùng bit nội suy của từng chỉ số. Cảm biến có hai dòng xung đột được ghi vào thống kê chất lượng. Mỗi chỉ số có tổng và mẫu số riêng.

Mã lô, số đo từng cảm biến và các tổng cộng dồn được ghi trong cùng một giao dịch. Gửi lại lô cùng nội dung giữ phiên bản cũ. Cùng phút nhưng khác checksum được ghi lỗi để đối chiếu. Lô đến lệch thứ tự cập nhật đúng ngày đo. Mốc gần nhất của màn hình căn cứ theo thời gian đo. Các tệp lô trước M11 cần có dấu `minute-ready` để đưa vào cơ chế theo dõi này.

## Kết quả dự báo

M11 đọc ORC sau khi xác minh `_FORECAST_READY`, manifest và SHA-256 theo bộ đọc M10. Thống kê gắn với `forecast_id`, mốc chốt và chân trời dự báo. Dashboard chọn mốc chốt mới nhất. Nếu hai lượt cùng mốc chốt, M11 ưu tiên bản có dữ liệu Clean cập nhật hơn, rồi xét thời điểm công bố. Phạm vi thời gian của mỗi lượt có thể giao nhau. M11 hiển thị thống kê của một lượt cho từng chân trời. [Lịch và dữ liệu đầu vào M10](../M10/README.md)

## Chạy trên GO-MO

Chạy từ gốc dự án trong WSL GO-MO với Python đã có phụ thuộc của M10. Dùng vị trí SQLite trên filesystem Linux của WSL.

~~~bash
GOMO_FORECAST_PYTHON="$PWD/.venv-m10/bin/python" \
  bash M11/run.sh --db /var/lib/gomo/realtime/live.sqlite
~~~

Mở [dashboard cục bộ](http://127.0.0.1:8765/). Chọn luồng, lượt dự báo và ID cảm biến. API trả cùng số liệu qua `/api/status?stream=<luồng>&sensor=<ID>&forecast_sensor=<ID>&forecast_id=<sha256>`. Các bộ lọc có thể bỏ trống để xem kết quả mới nhất. Gốc Forecast mặc định là `/gomo/forecast`. Truyền `--forecast-root` một hoặc nhiều lần để sử dụng các vùng Forecast đã chọn.

Tạo một luồng demo mới bằng lệnh dưới đây ở cửa sổ WSL khác. Chọn hậu tố luồng chưa dùng nếu chạy lại.

~~~bash
bash M02/simulate.sh --start 2025-01-17T01:00 --minutes 10 --sensors 300 \
  --minute-only --output tests/runtime/sim_m11_demo
~~~

M11 đọc kết quả M10 khi workflow hoặc lệnh M10 công bố, theo cấu hình chạy dự báo hiện hành. Các bảng M06/M08 vẫn cung cấp số liệu theo cửa sổ giờ đã xác minh. Lũy kế trên dashboard tính từ các lô phút M11 đã nhận của luồng và ngày được hiển thị.

## Demo trực tiếp

Chạy từ PowerShell tại thư mục gốc dự án.

~~~powershell
wsl -d GO-MO -u gomo -- bash M11/demo.sh
~~~

Script chờ HDFS thoát safe mode trước khi mở dashboard và phát lô đầu tiên. Nếu HDFS chưa sẵn sàng sau 120 giây, script báo lỗi để kiểm tra NameNode và DataNode.

Mở [dashboard demo](http://127.0.0.1:8766/) ngay sau khi lệnh in địa chỉ. Thanh tiến độ cho biết số lô đã thống kê và số lượt dự báo có thể xem. Khi có dữ liệu mới, màn hình đánh dấu vùng vừa cập nhật và ghi giờ nhận kết quả. Mặc định 300 cảm biến mô phỏng phát 10 lô, mỗi lô cách khoảng 25 giây theo đồng hồ demo. Mỗi lô tiến thêm một phút trên dòng thời gian mô phỏng. M10 chạy checkpoint từ hai mốc Clean lịch sử 02:45 và 03:45 ngày 01/01/2022 theo giờ Madrid. Khi lượt mới đến, dashboard đổi mặc định sang mốc chốt mới nhất.

Nhấn `Ctrl+C` trong cửa sổ chạy để dừng dashboard. Mỗi lần chạy dùng một luồng, cơ sở dữ liệu và vùng Forecast riêng. Khi chạy trong WSL, có thể đặt `GOMO_DEMO_PORT`, `GOMO_DEMO_BATCHES` và `GOMO_DEMO_INTERVAL` trước lệnh `bash M11/demo.sh`. Đặt `GOMO_DEMO_CLEAN_FIRST` và `GOMO_DEMO_CLEAN_SECOND` để dùng hai dấu `_CLEAN_READY` khác theo thứ tự thời gian. Script ưu tiên `GOMO_FORECAST_PYTHON`, sau đó tìm môi trường `.venv-m10` và môi trường M10 đã cài trên cụm GO-MO.

Nếu cửa sổ demo trước vẫn đang chạy, có thể mở một lượt mới trên cổng khác.

~~~powershell
wsl -d GO-MO -u gomo -- env GOMO_DEMO_PORT=8767 bash M11/demo.sh
~~~

## Kiểm tra

~~~bash
python -B -m unittest -v M11.test_realtime M10.test_m10
~~~

Bộ thử bao phủ số 0 hợp lệ, cảm biến vắng, bản ghi lỗi và trùng, lô đến lệch thứ tự, gửi lại, giao dịch bị gián đoạn và hai lượt dự báo có chân trời giao nhau. `tests/check_m11_live.py` đối chiếu dashboard và SQLite với luồng mô phỏng 300 cảm biến và ORC thực trên HDFS.

Ca GO-MO ngày 09/12/2026 công bố đủ 10 phiên bản từ 10 lô của 300 cảm biến mô phỏng. Mỗi bản thống kê xuất hiện sau 6,9–12,2 giây tính từ khi tệp CSV được ghi xong vào HDFS. Một lượt chạy checkpoint M10 trên Clean đã xác minh tạo 53.268 dòng cho 4.439 cảm biến. M11 đối chiếu đủ 12 mốc và công bố sau 16,8 giây tính từ dấu `_FORECAST_READY`. API đọc được cả hai cấp sau khi khởi động lại dashboard. [Biên bản đối chiếu](../tests/runtime/m11_live_20261209/acceptance.json)

