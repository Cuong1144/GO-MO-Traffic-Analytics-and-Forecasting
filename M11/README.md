# M11 · Thống kê giao thông trực tiếp

> V2 phục vụ dashboard và trang chi tiết qua cổng 28888. Xem [phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md). Các lệnh chạy trên GO-MO bên dưới thuộc bản nền V1.

[G03 của M14](../M14/README.md) ghi lô phút vào cùng SQLite với M11. Dashboard hiển thị W1 dài 5, 15, 30 và 60 phút, số mẫu và trung bình từng chỉ số. Phần dự báo mặc định chỉ hiện mốc còn ở tương lai. Chọn **Xem cả mốc đã qua** để xem các lượt lịch sử.

Để nhận dự báo từ [G06 của M16](../M16/README.md), dùng cùng đường dẫn SQLite cho cả hai tiến trình. API `/api/status` trả `forecast_pending` bên cạnh lượt hoàn chỉnh hiện tại. Khi G07 công bố cùng `forecast_id` qua HDFS, M11 giữ một bản duy nhất.

Dùng `--raw-preview <tệp.json>` để xem mẫu gần nhất mà Kafka đã xác nhận, độ phân giải 1 hoặc 15 phút và thời điểm đo theo Madrid. [Cách phát thử từ M13](../M13/README.md#xem-trên-m11). Mẫu thô nằm riêng với thống kê phút để tránh đưa số đo 15 phút vào W1.

M11 theo dõi hai điểm công bố trên HDFS. Hai luồng được đọc riêng để một lượt tải ORC dự báo không giữ hàng lô phút. Dashboard dùng một giao dịch đọc SQLite và tự làm mới sau mỗi hai giây. Nhật ký ghi thời điểm M11 công bố từng phiên bản.

| Nguồn | Toàn mạng | Từng cảm biến |
|---|---|---|
| Lô phút của M02 | Số cảm biến gửi, vắng hoặc có bản ghi lỗi. Giá trị bình quân của lô và lũy kế trong ngày theo từng chỉ số. | Số đo gần nhất, lũy kế trong ngày, bình quân 15 phút gần nhất và chênh lệch lưu lượng giữa hai phút liền nhau có số đo hợp lệ. |
| Bản công bố M10 | Số cảm biến và giá trị trung bình, nhỏ nhất, lớn nhất theo từng mốc dự báo của lượt đang hiển thị. | Lưu lượng và độ chiếm dụng ở từng mốc dự báo. |

## Giám sát Kafka

[M17](../M17/README.md) ghi ảnh chụp trạng thái vào `/var/lib/gomo/m17/status.json`. M11 đọc tệp này khi có, hiển thị độ trễ, số bản chưa đọc, lỗi và cảnh báo ở cuối trang. Có thể đổi đường dẫn bằng `--monitor`. API trả trường `monitor` kèm `stale` nếu tệp đã cũ.

## Chọn nguồn theo luồng

[M15/G05](../M15/README.md) dùng chung `--db` với M11 để hiển thị tiến độ W3, ID ngoài checkpoint, độ phủ và lý do bỏ lượt. API trả danh sách `w3`, có thể lọc bằng `forecast_stream`.

Khởi động M11 trước để lưu cấu hình vào SQLite. Từ gốc dự án trong WSL GO-MO, mở ba terminal dùng cùng đường dẫn. Ví dụ nhận số đo và dự báo của `sim_demo14` qua Kafka, nhận dự báo lô M10 qua HDFS.

~~~bash
# Terminal 1
bash M11/run.sh \
  --db /var/lib/gomo/m16/dashboard.sqlite --source sim_demo14=kafka --source M10=hdfs

# Terminal 2
bash M14/run.sh G03 --db /var/lib/gomo/m16/dashboard.sqlite

# Terminal 3
bash M16/run.sh G06 --db /var/lib/gomo/m16/dashboard.sqlite
~~~

Mỗi `--source LUỒNG=kafka|hdfs|auto` áp dụng cho các lô mới của luồng đó. Mặc định `auto` chấp nhận cả hai đường. Khởi động lại M11 với cấu hình mới để đổi nguồn. Các luồng không khai báo giữ cấu hình cũ. M10 là tên dành cho manifest lô thiếu `stream_id`. G03 và G06 giữ dữ liệu Kafka chờ xử lý trong SQLite khi chọn HDFS. Khi chuyển lại Kafka, khởi động lại worker để xử lý dữ liệu chờ. Với lần phát lại đã kết thúc, dùng [mốc chốt G03](../M14/README.md). M11 không khởi chạy các consumer. Dùng `--read-only` để tắt hai tiến trình quét marker HDFS.

API trả `observed.selected_source` cho cấu hình hiện tại và `latest.source`, `latest.data_version` cho lô đã ghi. Đổi nguồn giữ nguyên lịch sử. M11 so khớp từng ID và ba số đo đã lọc theo cùng luồng và phút UTC khi hai đường dùng checksum khác nhau. Khác nội dung sẽ báo lỗi và giữ lô đã ghi. Dự báo dùng `forecast_id` làm phiên bản và giữ `window_version` khi có. Bộ lọc `forecast_stream` độc lập với `stream` để hỗ trợ demo có nguồn phút và dự báo khác nhau.

W1 hiển thị số mẫu nhận và độ phủ từng chỉ số theo mẫu kỳ vọng trong 5, 15, 30 và 60 phút. Độ phủ toàn mạng để trống khi chưa biết danh sách cảm biến dự kiến. Độ phủ dự báo là tỷ lệ cảm biến có lịch sử. Tuổi bản dự báo tính từ lúc M11 công bố lượt hoàn chỉnh. Mốc chốt và thời gian đích tính theo giờ Madrid.

## Đối chiếu M08

[Lệnh điều hành](../M00/stack.ps1) bật `--read-only --auto-m08`. M11 theo dõi thư mục M08 của những ngày Madrid đã có lô phút trong SQLite qua WebHDFS, kể cả khi không quét các lô HDFS và dự báo M10. Khi chạy độc lập ở chế độ đọc HDFS thông thường, M11 cũng tự tìm M08. Mỗi lần quét chỉ đọc nội dung của các thư mục `run_id=...` chưa xử lý trong phiên, bỏ qua vùng staging. Khóa SQLite là luồng và giờ UTC. Bản lưu mới hơn theo thời gian HDFS được ưu tiên.

[Bộ liên kết M08](../M08/sources.py) kiểm tra SHA-256 của đầu vào M06 và lần theo từng giờ Clean tới `window.json`, checksum HDFS của Raw, `_G01_OWNER` và `_M02_READY`. Mỗi giờ có luồng, giờ Madrid và SHA-256 của CSV riêng trong `comparisons[].source`. Cách này giữ nguyên các manifest v3 đã lưu, kể cả khi một ngày có nhiều nguồn. Bản v3 thiếu bằng chứng nguồn vẫn đọc được qua `--m08 LUỒNG=hdfs:/đường/dẫn/bản/lưu` hoặc `--m08 LUỒNG=/đường/dẫn/bản/xuất`. Khi chỉ có nhãn thủ công, chênh lệch để trống. Bản v1 thiếu báo cáo phân loại chất lượng nên không dùng để so sánh.

Khi G03 đã nhận tới phút 59 và không có thời gian chờ bổ sung, G03 dùng giờ M08 đã liên kết để chốt phút cuối nếu từng ID của G01 có đúng 60 mẫu. M11 tính lại CSV theo từng cảm biến, bốn khoảng 15 phút và ba chỉ số. Lưu lượng trung bình làm tròn nửa lên rồi nhân 0,25 để ra lượt xe ước tính. M11 chỉ trừ khi đủ 60 phút liên tiếp của cùng luồng Kafka, khớp giờ, đơn vị, quy tắc chất lượng, độ phủ và SHA-256 CSV. Phiên bản nguồn ở đây là bản tổng hợp G01 giao cho Flume. Khi có nội suy, khôi phục, khác độ phủ hoặc thiếu bằng chứng, API trả `delta=null` và bảng hiển thị lý do. Tổng ngày chỉ lấy từ lô phút.

### Nghiệm thu trên GO-MO ngày 15/12/2026

[Kết quả](../tests/runtime/m08_m11_20261215/acceptance.json) dùng bản M08 v3 của luồng mô phỏng `sim_g01_20261213` từ mục 03. Giờ 10:00 Madrid ngày 04/01/2022 có 60 phút × 12 cảm biến, 48 mốc lưu lượng. M11 và M08 đều ghi nhận 15.150 lượt xe ước tính. Chênh lệch bằng 0. [Trước](../tests/runtime/m08_m11_20261215/api1.json) và [sau](../tests/runtime/m08_m11_20261215/api2.json) khi mở lại M11, tổng ngày giữ nguyên 720 mẫu. [Phép thử](../tests/check_m08_m11.py) tái hiện 59 → 60 phút trên bản sao SQLite trong bộ nhớ và đọc lại HDFS hai lần. [Nhật ký 27 kiểm thử](../tests/runtime/m08_m11_20261215/unit.log).

## Lô phút và trạng thái cộng dồn

M02 ghi CSV vào `<gốc>/<luồng>/minute/YYYYMMDDTHHMM.csv`. Sau khi HDFS xác nhận ghi xong tệp, M02 ghi JSON cùng tên vào `minute-ready/`. JSON có `schema_version=1`, `sample_time`, `received_utc`, `rows`, `sha256` và có thể mang `expected_sensor_ids`. M11 đếm cảm biến vắng nếu biết danh sách dự kiến. Luồng có thể cấu hình bằng `--minute-root`. Mốc thu nhận lưu theo UTC, ngày báo cáo tính theo Madrid. Với giờ Madrid xuất hiện hai lần, nguồn ghi offset vào cả thời điểm đo và đuôi tên tệp, ví dụ `YYYYMMDDTHHMM+0100.csv`.

M11 đối chiếu checksum và thời điểm của từng dòng. Nếu có danh sách dự kiến, M11 cũng kiểm tra ID cảm biến. Với các chỉ số lấy từ quan sát gốc, M11 giữ số 0 hợp lệ của lưu lượng và độ chiếm dụng, nhận tốc độ dương và xét cờ chất lượng cùng bit nội suy của từng chỉ số. Cảm biến có hai dòng xung đột được ghi vào thống kê chất lượng. Mỗi chỉ số có tổng và mẫu số riêng.

Mã lô, số đo từng cảm biến và các tổng cộng dồn được ghi trong cùng một giao dịch. Gửi lại lô cùng nội dung giữ phiên bản cũ. Cùng phút nhưng khác checksum được ghi lỗi để đối chiếu. Lô đến lệch thứ tự cập nhật đúng ngày đo. Mốc gần nhất của màn hình căn cứ theo thời gian đo. Các tệp lô trước M11 cần có dấu `minute-ready` để đưa vào cơ chế theo dõi này.

## Kết quả dự báo

M11 đọc ORC sau khi xác minh `_FORECAST_READY`, manifest và SHA-256 theo bộ đọc M10. Thống kê gắn với `forecast_id`, mốc chốt và chân trời dự báo. Dashboard chọn mốc chốt mới nhất. Nếu hai lượt cùng mốc chốt, M11 ưu tiên bản có dữ liệu Clean cập nhật hơn, rồi xét thời điểm công bố. Phạm vi thời gian của mỗi lượt có thể giao nhau. M11 hiển thị thống kê của một lượt cho từng chân trời. [Lịch và dữ liệu đầu vào M10](../M10/README.md)

## Chạy trên GO-MO

Chạy từ gốc dự án trong WSL GO-MO với Python đã có phụ thuộc của M10. Dùng vị trí SQLite trên filesystem Linux của WSL.

~~~bash
bash M11/run.sh --db /var/lib/gomo/realtime/live.sqlite
~~~

Mở [dashboard cục bộ](http://127.0.0.1:8765/). Chọn luồng, lượt dự báo và ID cảm biến. API trả cùng số liệu qua `/api/status?stream=<luồng>&sensor=<ID>&forecast_sensor=<ID>&forecast_id=<sha256>`. Các bộ lọc có thể bỏ trống để xem kết quả mới nhất. Gốc Forecast mặc định là `/gomo/forecast`. Truyền `--forecast-root` một hoặc nhiều lần để sử dụng các vùng Forecast đã chọn.

Tạo một luồng demo mới bằng lệnh dưới đây ở cửa sổ WSL khác. Chọn hậu tố luồng chưa dùng nếu chạy lại.

~~~bash
bash M02/simulate.sh --start 2025-01-17T01:00 --minutes 10 --sensors 300 \
  --minute-only --output tests/runtime/sim_m11_demo
~~~

M11 đọc kết quả M10 khi workflow hoặc lệnh M10 công bố, theo cấu hình chạy dự báo hiện hành. Các bảng M06/M08 vẫn cung cấp số liệu theo cửa sổ giờ đã xác minh. Lũy kế trên dashboard tính từ các lô phút M11 đã nhận của luồng và ngày được hiển thị.

## Demo Kafka với checkpoint thật

Từ gốc dự án trên PowerShell, chạy một lệnh và mở URL có `?replay=history_demo_…` được in ra.

```powershell
wsl -d GO-MO -u root -- bash M11/demo.sh kafka
```

[Chế độ Kafka](kafka_demo.py) dùng chung bộ điều hành M00, khóa vận hành, cấu hình dịch vụ và lệnh phát M13 với [stack.sh](../M00/stack.sh). Mỗi lần tạo tên luồng mới. M13 phát lại CSV mô phỏng dùng ID từ `model_du_bao/best_model.pt`, 12 mốc từ 00:00 đến 02:45 ngày 05/01/2022 theo Madrid. Mặc định `--speed 120` cách nhau khoảng 7,5 giây mỗi mốc, `--timeout 1200` giới hạn thời gian chờ tính từ lúc khởi chạy M13.

Theo dõi mẫu Kafka đã xác nhận, tiến độ W3, dự báo toàn mạng và thời gian xử lý từng nhánh trên M17. Lag tính trên toàn cụm. Dữ liệu 15 phút đi thẳng vào W2, không tạo W1 hay giờ Flume. Khi M13 xác nhận xong, demo kiểm tra từng ID ở cả 12 mốc và đưa mốc cuối vào hàng đợi bền vững của G04, chỉ cho luồng này. Giới hạn cuối là 03:00 Madrid, không cần phát thêm mốc giả. G05 tự suy luận theo ngưỡng vận hành. Không dùng marker Clean chọn sẵn.

Demo đợi G01/G02 xác nhận offset cuối, so khớp G05, G06/M11 và G07, rồi đọc lại `manifest.json` và `_FORECAST_READY` trên HDFS. Kết quả nằm trong `tests/runtime/demo_<mã>/`. Khi hoàn thành hoặc nhấn Ctrl+C, demo dừng các dịch vụ nó đã mở. Nếu M11 đã chạy trước đó, URL tiếp tục dùng được. Khi chạy từ cụm đang tắt, xem kết quả sau khi dừng trong `result.json`. Chạy lại tạo luồng độc lập.

Ngày 15/12/2026, luồng `history_demo_9d6f1a98dc27` đạt 4.439/4.439 ID, W3 đủ 12 mốc, 53.268 dòng dự báo và lag cuối bằng 0. G06 và G07 cùng mã `90132a3d83ccae4036c52f120e2d551a57d5ec3e8448b081878a04e784fcb1b0`. Cả 19 dịch vụ có sẵn giữ nguyên PID. Xem ACK M13 (`tests/runtime/demo_9d6f1a98dc27/m13.json`), [M11 khi W3 đạt 5/12](../tests/runtime/p1_20261215/warming.txt), [M11 khi G07 đã lưu](../tests/runtime/p1_20261215/published.txt), dự báo và bằng chứng G07 (`tests/runtime/demo_9d6f1a98dc27/result.json`), M17 (`tests/runtime/demo_9d6f1a98dc27/m17.json`) và dịch vụ (`tests/runtime/demo_9d6f1a98dc27/services.json`).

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

Ca GO-MO ngày 09/12/2026 công bố đủ 10 phiên bản từ 10 lô của 300 cảm biến mô phỏng. Mỗi bản thống kê xuất hiện sau 6,9–12,2 giây tính từ khi tệp CSV được ghi xong vào HDFS. Một lượt chạy checkpoint M10 trên Clean đã xác minh tạo 53.268 dòng cho 4.439 cảm biến. M11 đối chiếu đủ 12 mốc và công bố sau 16,8 giây tính từ dấu `_FORECAST_READY`. API đọc được cả hai cấp sau khi khởi động lại dashboard. Biên bản đối chiếu (`tests/runtime/m11_live_20261209/acceptance.json`)
