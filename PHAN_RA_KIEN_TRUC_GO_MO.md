# GO-MO · Phân rã kiến trúc Lambda V2

[Bản HTML](pipeline-go-mo-lambda-2.html) · [PNG 3200 × 1800](pipeline-go-mo-lambda-2.png) · [Vận hành](V2_CA_NHAN.md) · [Phân rã V1 dự phòng](PHAN_RA_KIEN_TRUC_GO_MO_V1.md)

**V2 là bản chính của dự án cá nhân.** Hệ thống xử lý số đo theo phút để hiển thị sớm, dùng cùng các khoảng 15 phút cho dự báo và Batch, rồi đối chiếu hai cách tính theo giờ. Máy chạy V2 là `GO-MO-R1-LAB` trên ổ D. V1 giữ ở trạng thái tắt. P0 đã được gỡ.

![Luồng Kafka Raw sang lưu trữ và làm sạch, W1 sang thống kê, W2 sang dự báo và Batch, cuối cùng đối chiếu ở M11](pipeline-go-mo-lambda-2.png)

## 1. Đọc sơ đồ qua một cảm biến

Trong lượt `e2e4355`, cảm biến **1001** có lưu lượng **722 xe/giờ** ở 11:14 ngày 10/01/2022 theo giờ Madrid. Đây là số đo mô phỏng ở phút thứ 75. Có thể xem lại trên biểu đồ W1 khi lượt này đang được công bố.

1. M13 phát số đo lên Raw. G01 giữ bản gốc để kiểm toán. G02 đọc độc lập, kiểm tra số đo và phát bản sạch.
2. G03 cập nhật W1 ngay khi chốt phút. G04 dùng cùng đầu vào sạch và gộp 15 phút từ 11:00 đến hết 11:14 thành một khoảng W2.
3. G05 ghép lịch sử W2 của **toàn mạng**. Một số đo riêng lẻ của cảm biến 1001 chưa đủ để dự báo. G08 nhận cùng W2 để chuẩn bị Batch.
4. M07 kiểm tra dữ liệu G08 đã sẵn sàng rồi điều phối xử lý. M08 xác minh tổng hợp. M11 so sánh kết quả theo giờ với thống kê phút, đồng thời phục vụ dự báo.

Hai đại lượng **53.268** trong lượt này có ý nghĩa khác nhau. Đầu vào W2 có 4.439 cảm biến × 12 khoảng lịch sử. Đầu ra mô hình có 4.439 cảm biến × 12 mốc tương lai.

<a id="consumer-groups"></a>
## 2. Định tuyến Kafka

[Mã định tuyến](lambda2/p8/e2e/live.py#L16) đặt tên topic theo `gomo.<mã_lượt>.<hậu_tố>`. Mỗi topic dữ liệu có 3 phân vùng. G01–G08 là nhóm đọc, M00–M17 là mô-đun nghiệp vụ. M17 theo dõi **8 × 3 = 24** vị trí của nhóm đọc, dù bốn topic chỉ có 12 phân vùng dữ liệu. Không cộng lag của các nhóm để suy ra số bản ghi nguồn duy nhất.

| Nhóm | Topic vào | Trách nhiệm và đầu ra | Mã thực thi |
|---|---|---|---|
| G01 | `raw` | Ghi nhật ký SQLite và lưu bản gốc vào HDFS. Quyền đọc Raw của G02 độc lập với G01. | [Nạp và lưu](lambda2/p8/e2e/ingest.py#L73) |
| G02 | `raw` | Kiểm tra khóa, mã luồng và làm sạch bằng M14. Phát `clean`. | [Phát Clean](lambda2/p8/e2e/cleaner.py#L41) |
| G03 | `clean` | Chốt W1 theo phút và ghi trạng thái phục vụ. | [Nhận Clean](lambda2/p8/e2e/cleaner.py#L75) · [Bộ đệm](lambda2/p3/ring.py) |
| G04 | `clean` | Kiểm tra tính nhất quán với G03, tạo W2 và chuyển sang topic `w2`. | [Tổng hợp](lambda2/p8/e2e/stream.py) · [Phát W2](lambda2/p8/e2e/bus.py#L72) |
| G05 | `w2` | Ghép W3 và chạy SparseGWN-STID. Gửi các phần của một phiên dự báo lên `forecast`. | [Dự báo](lambda2/p8/e2e/bus.py#L92) |
| G06 | `forecast` | Ghép dự báo để phục vụ, kiểm tra dữ liệu khi chuyển sang kho đọc. | [Ghép phiên](lambda2/p8/e2e/bus.py#L109) · [Nạp](lambda2/p8/e2e/dashboard.py#L71) |
| G07 | `forecast` | Ghép độc lập, lưu ORC lên HDFS và đăng ký phân vùng Hive. | [Lưu dự báo](lambda2/p8/e2e/archive.py) |
| G08 | `w2` | Ghi nhận đủ khung, offset và phiên bản danh mục. Tạo `g08-ready` cho M07. | [Bàn giao](lambda2/p8/e2e/bus.py#L88) · [Kiểm tra](lambda2/p8/e2e/timer.py#L32) |

<a id="windows"></a>
## 3. Các cửa sổ và điều kiện kích hoạt

| Cửa sổ | Phạm vi | Khi nào tạo kết quả | Lượt 180 phút |
|---|---|---|---|
| W1 · G03 | Từng cảm biến và toàn mạng | Mỗi phút, duy trì các khoảng trượt 5, 15, 30, 60 phút và số liệu trong ngày Madrid. | 180 mốc |
| W2 · G04 | Mỗi cảm biến | Chốt từng khoảng 15 phút không chồng lấn. G05 và G08 đọc bằng hai nhóm riêng. | 12 khoảng |
| W3 · G05 | Toàn bộ 4.439 ID theo thứ tự của mô hình | Tích lũy 12 khung liên tiếp. Lượt này kiểm tra không thiếu khung và độ phủ tối thiểu 80%. | 11 lần tích lũy, 1 phiên dự báo |

**Điểm kích hoạt Batch.** [Bộ hẹn giờ systemd](lambda2/p8/e2e/clock.py) gọi [M07](lambda2/p8/e2e/timer.py#L65). Khi chưa có `g08-ready`, lịch ở trạng thái chờ. Khi có, M07 kiểm tra cụm Kafka, phiên bản danh mục, khung và tổng offset trước khi gọi [Batch](lambda2/p8/e2e/batch.py). Lịch gồm ba kỳ giờ và một kỳ `DAY` tổng hợp phạm vi lượt thử. Kỳ này không chứng minh đã xử lý đủ 24 giờ.

**Điểm công bố.** M07 không lấy dự báo làm điều kiện kích hoạt. Ngược lại, bước [công bố chung](lambda2/p8/e2e/dashboard.py#L150) kiểm tra kết quả Batch và dự báo, đối chiếu G06/G07, nạp MySQL và kiểm tra dữ liệu M11. Vì thế, nhánh Batch có thể xử lý độc lập trong khi trang chi tiết vẫn giữ bản đã xác minh trước đó.

## 4. Phân rã M00–M17

Bảng này ánh xạ chức năng của các mô-đun nền sang đường chạy V2. Một mô-đun có thể cung cấp hàm dùng chung mà không cần khởi động dịch vụ V1 cùng tên.

| Mô-đun | Vai trò trong V2 | Điểm kiểm tra |
|---|---|---|
| M00 | Vòng đời WSL2, tách mạng và kiểm tra dung lượng bằng [gomo.py](gomo.py). | Chỉ gọi `GO-MO-R1-LAB`, giao diện trên loopback. |
| M01, M03 | [Nhập danh mục Sensors](lambda2/p8/e2e/sensors.py) từ CSV và thông tin khả năng đo M01. | Cố định phiên bản danh mục dùng chung cho W2 và Batch. |
| M02, M04 | G01 và G08 đảm nhiệm đường nạp và lưu trên HDFS. | Raw phục vụ kiểm toán. Đầu vào Batch đến từ W2. Flume và Sqoop thuộc quy trình nền V1. |
| M05 | Ghép W2 với danh mục, ghi ORC và xác minh Clean. | [Batch](lambda2/p8/e2e/batch.py) ghi `_CLEAN_READY`. Clean trên HDFS khác topic `clean` theo phút. |
| M06, M07, M08 | Hive SQL, lịch systemd, kiểm chứng và chốt kết quả theo kỳ. | [Xác minh HDFS](lambda2/p8/e2e/verify.py). Đường V2 này không yêu cầu chạy Pig hay Oozie của V1. |
| M09 | [Graph WaveNet](M09/README.md) dùng cho khôi phục số đo ở quy trình riêng. | Lượt mô phỏng đủ dữ liệu không chứng minh chất lượng khôi phục M09. |
| M10, M15 | Mô hình dự báo và quản lý W3 cho G05. | [Kiểm tra và ghép dự báo](lambda2/p8/e2e/bus.py#L95) theo cùng mã phiên. |
| M11 | Đọc trạng thái phục vụ và đối chiếu giờ. | [Đối chiếu](lambda2/p8/e2e/dashboard.py#L127) từng giờ với 60 phút trực tiếp. |
| M12, M13 | Kafka KRaft riêng theo lượt và nguồn mô phỏng tăng tốc. | [Phát sự kiện](lambda2/p8/e2e/ingest.py#L43) và xác nhận offset. |
| M14 | Làm sạch, W1 và W2. | [So sánh dữ liệu hai nhánh](lambda2/p8/e2e/cleaner.py#L107). |
| M16 | Lưu Raw và tách phục vụ dự báo khỏi lưu trữ. | G01, G06 và G07 có trách nhiệm riêng. G08 là phần bổ sung của V2. |
| M17 | Đo offset, lag, độ tuổi và tình trạng lịch M07. | [Kiểm tra độc lập](lambda2/p8/e2e/acceptance.py#L10) và [kiểm tra mẫu khi Batch chạy](tests/cleanlab/audit.py#L49). |

## 5. Hai cách đọc dữ liệu

| Địa chỉ trên máy chạy V2 | Dữ liệu hiển thị |
|---|---|
| [Dashboard trực tiếp](http://127.0.0.1:28888/) | [Ảnh chụp trạng thái](lambda2/p8/resident/dashboard_snapshot.py) đọc nhật ký M17, W1 của cảm biến 1001 từ SQLite chỉ đọc, trạng thái M07 và biên nhận M08. Trang tự cập nhật mỗi 3 giây. |
| [Chi tiết M11](http://127.0.0.1:28888/details) | Bản đã xác minh gần nhất, gồm số đo, dự báo và kết quả đối chiếu. [API cho cảm biến 1001](http://127.0.0.1:28888/api/status?sensor=1001&forecast_sensor=1001). |

Khi có lượt mới, hai trang có thể hiển thị hai mã luồng khác nhau. Kiểm tra [trạng thái](http://127.0.0.1:28888/api/runtime) trước khi so sánh. Nút **Xem lại 180 phút** chỉ chạy lại biểu đồ trong trình duyệt.

<a id="kafka-tests"></a>
## 6. Mốc nghiệm thu sau khi gỡ P0

Ngày 24/12/2026, V2 khởi động nguội từ ổ D, phục hồi `e2e1080` và công bố `sim_e2e4355_053cdc51`. V1 vẫn tắt. [Hướng dẫn kiểm tra](V2_CA_NHAN.md) ghi lệnh và vị trí bằng chứng cục bộ.

| Phép kiểm tra | Kết quả của lượt `e2e4355` |
|---|---|
| Đầu vào | 4.439 ID × 180 phút mô phỏng = 799.020 bản ghi, 88 tệp Raw |
| Batch và dự báo | 4/4 tác vụ, 3/3 giờ khớp, 53.268 điểm dự báo |
| Giám sát | 117 mẫu M17, 15 mẫu trong lúc Batch chạy, lag cuối bằng 0 trên 24 vị trí |
| Thời gian | Toàn lượt 619,921 giây, trong đó M17 theo dõi 582,204 giây. API M11 p95 khoảng 31 ms. [So sánh 5 lượt](benchmarks/README.md). |
| Giới hạn | 3 lần `/data` trả 503 ở đầu lượt rồi tự phục hồi. Chưa xác nhận nguồn trực tiếp 60 giây, độ bền 24/7 hay tích hợp với consumer ngoài. |

## 7. Tra cứu thiết kế cũ

- [Phân rã V1](PHAN_RA_KIEN_TRUC_GO_MO_V1.md) và [sơ đồ V1](pipeline-go-mo-lambda.html) giữ chi tiết 7 nhóm, 21 vị trí Kafka và các bước vận hành dự phòng.
- [Sơ đồ thiết kế V2 ban đầu](pipeline-go-mo-lambda-2-plan.html) giữ các nhánh dự kiến như hiệu chỉnh, DLQ và khôi phục. [Kế hoạch chuyển đổi](KE_HOACH_CHUYEN_DOI_GO_MO_LAMBDA_2.md) ghi lại các giai đoạn thử và điều kiện chuyển hệ thống thật.
