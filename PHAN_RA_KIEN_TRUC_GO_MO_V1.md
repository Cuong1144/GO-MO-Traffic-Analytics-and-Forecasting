# GO-MO V1 · Kiến trúc dự phòng

[Sơ đồ V1](docs/images/archive/architecture-v1.png) · [Cách chạy](README.vi.md#chuẩn-bị-dữ-liệu-và-chạy-v1-dự-phòng) · [Kiến trúc V2](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Kiểm thử cùng nguồn](tests/NGHIEM_THU_07.md)

V1 chạy trên WSL `GO-MO`. Nhánh Kafka cập nhật dashboard theo phút. Nhánh Hadoop nhận dữ liệu qua Flume và Sqoop, sau đó Oozie điều phối xử lý theo giờ.

## Mô-đun và đầu ra

| Mã | Module | Công nghệ | Đầu ra chính |
|---|---|---|---|
| [M00](M00/README.md) | Hạ tầng | Linux, Java, Hadoop, YARN, Python, PyTorch | Môi trường chạy các tác vụ |
| [M01](M01/README.md) | Chuẩn bị dữ liệu | Python, C++, CSV | Schema, hồ sơ nguồn, danh mục khả năng đo và quy tắc cho M09 |
| [M02](M02/README.md) | Thu thập dữ liệu giao thông | Python, Flume | Raw Traffic và `_READY` |
| [M03](M03/README.md) | Nhập thông tin cảm biến | MySQL, Sqoop | Raw Sensors theo snapshot và metadata có phiên bản |
| [M04](M04/README.md) | Lưu trữ dữ liệu thô | HDFS, Hive | Phân vùng Raw và bảng ngoài |
| [M05](M05/README.md) | Làm sạch và kết hợp dữ liệu | Hive, Tez, ORC | Clean, bảng chất lượng và manifest phiên bản |
| **[M09](M09/README.md)** | **Khôi phục số đo** | **Hive, Tez, Graph WaveNet, PyTorch** | **Recovered Data và `_RECOVERED_READY`** |
| **[M10](M10/README.md)** | **Dự báo giao thông** | **Python, PyTorch, SparseGWN-STID, PyArrow, HDFS, Hive** | **Forecast Data và `_FORECAST_READY`** |
| **[M11](M11/README.md)** | **Thống kê giao thông trực tiếp** | **Python, HDFS, Kafka, SQLite** | **Dashboard và API cho toàn mạng và từng cảm biến** |
| [M06](M06/README.md) | Phân tích dữ liệu | Hive, Pig, Tez | ORC theo lượt chạy, manifest, kết quả và độ phủ |
| [M07](M07/README.md) | Điều phối quy trình | Oozie | Coordinator, workflow, manifest đầu vào và trạng thái action |
| [M08](M08/README.md) | Lưu trữ và kiểm tra kết quả | HDFS, Hive, Python | Bản lưu kiểm chứng theo lượt chạy |
| [M12](M12/README.md) | Hạ tầng sự kiện | Kafka, KRaft | Topic, partition và chính sách lưu |
| [M13](M13/README.md) | Phát số đo | Python, Kafka Producer | `gomo.traffic.raw` |
| [M14](M14/README.md) | Làm sạch, thống kê và tổng hợp | Python, Kafka, SQLite | Số liệu W1, topic Clean và mốc W2 |
| [M15](M15/README.md) | Dự báo trực tiếp | Python, PyTorch, M10 | Cửa sổ W3 và `gomo.forecast` |
| [M16](M16/README.md) | Lưu trữ và chuyển kết quả cho M11 | Kafka, Flume, HDFS, Hive, SQLite | Dữ liệu gốc, bản dự báo đã lưu và dữ liệu hiển thị |
| [M17](M17/README.md) | Giám sát và cảnh báo | Chỉ số Kafka và nhật ký ứng dụng | Độ trễ từng nhánh, độ phủ và lỗi |

<a id="consumer-groups"></a>

## Bảy nhóm đọc Kafka

| Nhóm và module | `group.id` | Topic đọc | Xử lý và nơi nhận |
|---|---|---|---|
| G01 · M16 | `gomo-raw-archive` | `gomo.traffic.raw` | Lưu nguồn trên HDFS, chuẩn bị lô giờ cho M02. |
| G02 · M14 | `gomo-cleaning` | `gomo.traffic.raw` | Kiểm tra, loại trùng và phát `gomo.traffic.clean`. |
| G03 · M14 | `gomo-statistics` | `gomo.traffic.clean` | Chốt thống kê W1 vào SQLite cho M11. |
| G04 · M14 | `gomo-aggregation` | `gomo.traffic.clean` | Tổng hợp W2 hoặc giữ nguyên mốc lịch sử 15 phút, phát `gomo.traffic.15m`. |
| G05 · M15 | `gomo-inference` | `gomo.traffic.15m` | Ghép W3 toàn mạng, gọi M10 và phát `gomo.forecast`. |
| G06 · M16 | `gomo-forecast-serving` | `gomo.forecast` | Kiểm tra đủ một lượt, ghi SQLite cho M11. |
| G07 · M16 | `gomo-forecast-archive` | `gomo.forecast` | Xác minh và lưu ORC, manifest, phân vùng Hive và dấu hoàn tất. |

<a id="windows"></a>

## Cửa sổ thời gian

| Cửa sổ | Nơi giữ trạng thái | Phạm vi và bước dịch | Ví dụ và đầu ra |
|---|---|---|---|
| **W1 · Trượt** | M14/G03, SQLite của M11 | Theo cảm biến và luồng, dài 5, 15, 30 hoặc 60 phút, dịch 1 phút | Lúc 10:04, trung bình 5 phút dùng 10:00–10:04. Lúc 10:05 bỏ 10:00, thêm 10:05. Mỗi chỉ số có số mẫu hợp lệ riêng. |
| **W2 · Cố định, không chồng lấn** | M14/G04 | Từng cảm biến, 15 phút, dịch 15 phút | Khoảng `[10:00, 10:15)` gồm 10:00–10:14. Phát một bản ghi nhãn 10:00 kèm số mẫu hợp lệ và độ phủ. |
| **W3 · Trượt toàn mạng** | M15/G05 | 12 mốc liên tiếp cách 15 phút, dịch 1 mốc | Từ 07:15–10:00 dịch sang 07:30–10:15. Giữ 11 ma trận cũ, thêm một ma trận mới rồi gọi M10 một lần. |

## Điều kiện bàn giao

| Dữ liệu hoặc tín hiệu | Module ghi | Module đọc | Điều kiện bàn giao |
|---|---|---|---|
| Sự kiện Kafka và cửa sổ | M13, M14, M15 | G01–G07 theo [bảng định tuyến](#consumer-groups) | Phân biệt luồng, độ phân giải và phiên bản. Chốt theo [W1–W3](#windows). |
| Thống kê và dự báo trực tiếp | M14/G03, M16/G06 | M11 | Giao dịch SQLite đã hoàn tất cho từng phút hoặc từng `forecast_id`. G07 lưu riêng, không chặn M11. |
| Raw Traffic và `_READY` | M02 | M07, M05 | Tệp lô đã đóng, đã đối chiếu và đã đăng ký trong Hive. Dấu UTC trỏ đúng giờ Raw Madrid. |
| Raw Sensors và snapshot | M03 | M05, M09 | Có snapshot bất biến theo nội dung, tập ID duy nhất và metadata đã xác minh tương ứng. |
| Clean và thông tin `_CLEAN_READY` | M05 ghi Clean. M07 gọi Verify Clean và ghi dấu. | M07, M09, M06, M10 | Bảng Clean và chất lượng khớp nhau. Ghi phiên bản, danh sách phân vùng, snapshot, mốc chốt và số đo đối chiếu. |
| Recovered Data và `_RECOVERED_READY` | M09 Verify & Publish, được M07 gọi | M07 Plan Analytics | Tệp ORC đã qua kiểm tra. Manifest có phạm vi đích, phiên bản Clean đích và ngữ cảnh, phiên bản mô hình, scaler và checksum. |
| Forecast Data và `_FORECAST_READY` | M10 | Truy vấn Hive, báo cáo và demo dự báo | ORC và phân vùng Hive đã được xác minh. Manifest ghi mốc chốt, phiên bản Clean, checksum checkpoint, độ phủ và checksum ORC. |
| Manifest đầu vào và ORC theo lượt chạy | M07 chốt phiên bản. M06 dựng bộ ORC dùng chung và kiểm tra trước Fork. | M06 Hive, M06 Pig, M08 | Hai nhánh đọc từ cùng đường dẫn và cùng danh sách phiên bản. Nếu một tham chiếu thay đổi hoặc thiếu, yêu cầu xác minh lại trước khi chạy. |
| HDFS Results và bản lưu | M06 ghi đầu ra. M08 xác minh và công bố bản lưu. | Báo cáo, demo và đối chiếu | Hai nhánh đã hoàn thành. Manifest và checksum cho phép truy lại tập dữ liệu đầu vào, trạng thái khôi phục và phiên bản kết quả. |

**Định danh để chạy lại** — `run_id` định danh lượt thực thi. `recovery_id` định danh lần khôi phục theo cửa sổ đích, bộ phiên bản Clean đích và ngữ cảnh, phiên bản mô hình/scaler và cấu hình khôi phục. `forecast_id` định danh phiên dự báo theo mốc chốt, cửa sổ, phiên bản Clean, snapshot và checksum checkpoint. Hai lần thử cùng định danh chỉ dùng lại kết quả đã xác minh. Cấu hình hoặc dữ liệu thay đổi được công bố dưới phiên bản mới. Lượt phân tích đã qua Fork dùng đúng manifest của nó khi kiểm tra và lưu.

<a id="kafka-tests"></a>

## Kiểm thử

| Ca thử | Tiêu chí đạt |
|---|---|
| Đã đạt · Tạm dừng G01 và G07 | G03 vẫn cập nhật. G06 vẫn công bố dự báo mới. Khi nối lại trong thời hạn lưu, hai nhóm lưu trữ đọc bù đủ dữ liệu. |
| Đã đạt · Phát 15 phút đủ 4.439 cảm biến, sau đó gửi lại một phần | 66.585 khóa phút duy nhất. W1 không cộng trùng, W2 tạo đúng 4.439 khóa cảm biến cho một mốc. |
| Phát lại cùng 13 mốc Clean 15 phút | W2 không tổng hợp lần hai. W3 tạo hai cửa sổ liên tiếp, chung 11 mốc. So sánh tensor, mặt nạ và dự báo với M10 trên cùng đầu vào và checkpoint. |
| Thiếu một cảm biến hoặc một mốc, có bản đến muộn | Giữ đúng trục ID và lưới thời gian. Báo độ phủ, chờ hoặc bỏ lượt theo cấu hình. Không ghi đè im lặng bản đã chốt. |
| Dừng G05 giữa cửa sổ, dừng G06 khi mới nhận một phần | Sau khởi động lại có đủ lịch sử, mỗi phiên chỉ xuất hiện một lần. M11 không hiển thị lượt thiếu dòng. |
| Đối chiếu một giờ đã xác minh | So sánh thống kê M11 với M08 trên cùng tập quan sát và quy tắc. Tách chênh lệch do dữ liệu muộn, nội suy hoặc khôi phục M09. |
