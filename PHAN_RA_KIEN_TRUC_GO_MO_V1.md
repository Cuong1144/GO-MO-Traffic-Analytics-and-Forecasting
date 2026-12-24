# Phân rã kiến trúc GO-MO V1 · Bản dự phòng

> Tài liệu này giữ nguyên thiết kế và kết quả nghiệm thu V1. Xem [bản V2 đang dùng](PHAN_RA_KIEN_TRUC_GO_MO.md) để tra G08, lịch Batch và 24 vị trí Kafka.

**[Sơ đồ tổng GO-MO · Kafka và kiến trúc Lambda](./pipeline-go-mo-lambda.html)** · [Ảnh PNG độ phân giải cao](./pipeline-go-mo-lambda.png) · [Bảy Consumer Group](#consumer-groups) · [Ba cửa sổ thời gian](#windows) · [Nghiệm thu Kafka](#kafka-tests)

**Thiết kế đã chọn** gồm 18 module M00–M17. Kafka phân phối cùng một luồng đo cho hai nhánh độc lập. M11 phục vụ số liệu mới nhất và cho phép đối chiếu với kết quả theo lô. Bảng dưới mô tả kiến trúc đích.

| Tầng | Luồng xử lý | Kết quả |
|---|---|---|
| Xử lý theo lô (Batch Layer) | G01 lưu nguồn gốc. M02–M05 chuẩn bị dữ liệu theo giờ và ghép danh mục cảm biến. M07 điều phối M09 khi cần khôi phục, M06 chạy Hive/Pig và M08 kiểm chứng. | Lịch sử trên HDFS, bảng Hive và bản lưu có thể truy vết. M10 có thể chạy lại trên Clean đã xác minh. |
| Xử lý tức thời (Speed Layer) | G02 làm sạch. G03 cập nhật thống kê từng phút. G04 tổng hợp theo khoảng 15 phút. G05 ghép cửa sổ toàn mạng và gọi mô hình M10. | Thống kê trượt và dự báo mới mỗi khi chốt được một mốc 15 phút. |
| Cung cấp kết quả (Serving Layer) | M11 đọc SQLite do G03 và G06 cập nhật. G07 lưu dự báo vào HDFS/Hive độc lập với G06. | Dashboard và API hiển thị số đo, dự báo, độ phủ và thời điểm công bố. Kết quả M08 dùng để đối chiếu khi đã xác minh. |

**Trạng thái triển khai.** M00–M17 đã có mã nguồn. M11 theo dõi HDFS và có thể xem trước mẫu thô đã gửi từ M13. Workflow M07 từ `v17-m10` tự gọi M10 theo lô sau Verify Clean. M12 đã có hạ tầng Kafka trên WSL2. M14 đã chốt W1 cho M11 và phát W2. M15 đã chạy G05 với checkpoint thật. M17 đã kiểm thử phục hồi sau gián đoạn trên Kafka. Các sơ đồ dưới đây mô tả từng phần của hệ thống trước khi bổ sung Kafka.

[Sơ đồ GO-MO với Graph WaveNet và Oozie](./pipeline-go-mo-graphwavenet.html) · [Sơ đồ kết nối nhánh dự báo M10](./pipeline-go-mo-forecast.html) · [Sơ đồ kiến trúc gốc](./mermaid-diagram.png)

## 1. Tổng quan các module

| Mã | Module | Công nghệ | Đầu ra chính | Trạng thái đối với pipeline mới |
|---|---|---|---|---|
| M00 | Hạ tầng | Linux, Java, Hadoop, YARN, Python, PyTorch | Môi trường chạy các tác vụ | Đã xác minh PyTorch trong Oozie Shell Action trên WSL2 GO-MO. |
| M01 | Chuẩn bị dữ liệu | Python, C++, CSV | Schema, hồ sơ nguồn, danh mục khả năng đo và quy tắc cho M09 | Đã đối chiếu CSV 2022–2024 và tạo danh mục theo tháng. |
| M02 | Thu thập dữ liệu giao thông | Python, Flume | Raw Traffic và `_READY` | Dùng luồng tiếp nhận và đối chiếu đã có. |
| M03 | Nhập thông tin cảm biến | MySQL, Sqoop | Raw Sensors theo snapshot và metadata có phiên bản | Liên kết hồ sơ M01 với snapshot. Lưu thời gian hiệu lực và lịch khi nguồn cung cấp. |
| M04 | Lưu trữ dữ liệu thô | HDFS, Hive | Phân vùng Raw và bảng ngoài | Có cấu trúc Raw. Dùng cùng quy ước staging cho các vùng bổ sung. |
| M05 | Làm sạch và kết hợp dữ liệu | Hive, Tez, ORC | Clean, bảng chất lượng và manifest phiên bản | Xác minh phân vùng đích và cung cấp manifest cho M07 ghi `_CLEAN_READY`. |
| **M09** | **Khôi phục số đo** | **Hive, Tez, Graph WaveNet, PyTorch** | **Recovered Data và `_RECOVERED_READY`** | Đã triển khai chạy lô và đăng ký gói mô hình huấn luyện trên mẫu GO-MO. |
| **M10** | **Dự báo giao thông** | **Python, PyTorch, SparseGWN-STID, PyArrow, HDFS, Hive** | **Forecast Data và `_FORECAST_READY`** | Có lệnh chạy lô và ca nghiệm thu trên cụm với checkpoint thật. |
| **M11** | **Thống kê giao thông trực tiếp** | **Python, HDFS, Kafka, SQLite** | **Dashboard và API cho toàn mạng và từng cảm biến** | Chọn nguồn theo luồng, xem W1 và đối chiếu M08 v3. [Cách chạy](M11/README.md) |
| M06 | Phân tích dữ liệu | Hive, Pig, Tez | ORC theo lượt chạy, manifest, kết quả và độ phủ | Dùng Clean đã xác minh và số khôi phục được chọn theo manifest. |
| M07 | Điều phối quy trình | Oozie | Coordinator, workflow, manifest đầu vào và trạng thái action | [Workflow M07](M07/README.md) có Verify Clean, Shell Action M10, Decision và sub-workflow M09. |
| M08 | Lưu trữ và kiểm tra kết quả | HDFS, Hive, Python | Bản lưu kiểm chứng theo lượt chạy | Đối chiếu Hive/Pig theo manifest Clean hoặc Clean + Recovered và phục hồi công bố theo checksum. |
| M12 | Hạ tầng sự kiện | Kafka, KRaft | Topic, partition và chính sách lưu | [Đã kiểm thử trên GO-MO](M12/README.md) |
| M13 | Phát số đo | Python, Kafka Producer | `gomo.traffic.raw` | [Đã kiểm thử ba nguồn](M13/README.md) |
| M14 | Làm sạch, thống kê và tổng hợp | Python, Kafka, SQLite | Số liệu W1, topic Clean và mốc W2 | [Đã kiểm thử G02–G04](M14/README.md) |
| M15 | Dự báo trực tiếp | Python, PyTorch, M10 | Cửa sổ W3 và `gomo.forecast` | [Đã kiểm thử G05](M15/README.md) |
| M16 | Lưu trữ và chuyển kết quả cho M11 | Kafka, Flume, HDFS, Hive, SQLite | Dữ liệu gốc, bản dự báo đã lưu và dữ liệu hiển thị | [Đã kiểm thử G01, G06, G07](M16/README.md) |
| M17 | Giám sát và cảnh báo | Chỉ số Kafka và nhật ký ứng dụng | Độ trễ từng nhánh, độ phủ và lỗi | [Đã kiểm thử G01–G07](M17/README.md) |

**Chi tiết luồng Hadoop theo lô.** Luồng CSV trực tiếp được giữ để nạp lịch sử. Trong kiến trúc Lambda, G01 cũng cấp lô cho M02 sau khi chuẩn hóa tần suất. M09 khôi phục các số đo quá khứ cho phân tích. M10 dự báo các mốc tương lai từ Clean. M15 chỉ tái sử dụng phần suy luận của M10.

```text
Traffic CSV → M02 Flume → M04 Raw Traffic ─┐
Sensors CSV → M03 Sqoop → M04 Raw Sensors ─┴→ M05 Clean

M05 Clean → M07 Verify Clean → _CLEAN_READY
   ↓
M10 Chuẩn bị cửa sổ → SparseGWN-STID → HDFS Forecast và _FORECAST_READY
   ↓
Oozie Decision
├─ Bỏ qua khôi phục → Plan Analytics chọn Clean đã xác minh
└─ M09 Khôi phục → Verify & Publish
   ├─ OK và _RECOVERED_READY hợp lệ → Plan Analytics chọn Clean + Recovered Data
   └─ Lỗi hoặc hết thời gian → Plan Analytics chọn Clean đã xác minh

Plan Analytics → Oozie Fork → M06 Hive và Pig → Oozie Join
Oozie Join → M08 Verify & Archive → HDFS Results
```

M00 cấp môi trường chạy. M01 cấp schema, quy ước chất lượng và danh mục khả năng đo. M09 nằm giữa M05 và M06 trong thứ tự thực thi. Dấu `[x]` biểu thị nghiệp vụ có mã hoặc minh chứng đã nêu trong từng mục. Dấu `[ ]` là công việc được đặc tả cho bản tích hợp.

## 2. Chi tiết từng module

### M00. Thiết lập hạ tầng

[Cấu hình cụm và cách chạy kiểm thử M00](./M00/README.md)

M00 là phần hạ tầng bổ sung để triển khai các thành phần trong sơ đồ.

**Đầu vào** — Cấu hình WSL2 một nút, các gói Hadoop và công cụ đã dùng cho pipeline gốc, cùng yêu cầu tài nguyên của bộ mô hình khôi phục.

- [x] **M00.1** Chuẩn bị môi trường Linux và Java.
- [x] **M00.2** Cài đặt Hadoop, cấu hình HDFS và YARN.
- [x] **M00.3** Cài đặt và cấu hình MySQL.
- [x] **M00.4** Cài đặt Hive và cấu hình Hive Metastore.
- [x] **M00.5** Cài đặt Apache Tez.
- [x] **M00.6** Cài đặt Apache Flume.
- [x] **M00.7** Cài đặt Apache Sqoop.
- [x] **M00.8** Cài đặt Apache Pig.
- [x] **M00.9** Cài đặt Apache Oozie.
- [x] **M00.10** Kiểm tra tính tương thích giữa các phiên bản và kết nối giữa các dịch vụ.
- [x] **M00.11** Chuẩn bị Python và PyTorch cho môi trường của Oozie Shell Action. Khóa phiên bản phụ thuộc, kiểm tra quyền đọc checkpoint và quyền ghi staging trên HDFS bằng tài khoản chạy action.
- [x] **M00.12** Đo bộ nhớ và thời gian của một lô khôi phục nhỏ. Cấu hình tài nguyên launcher và giới hạn thời gian chạy theo kết quả đo trên cụm.

**Đầu ra** — Môi trường có thể ghi đọc HDFS, chạy các tác vụ Hadoop và nạp được mô hình PyTorch trong đúng container thực thi.

**Nghiệm thu phần bổ sung** — Một Shell Action nạp được checkpoint, chạy một tensor thử, trả đúng kích thước đầu ra và ghi được tệp thử vào staging trên HDFS. Log ghi phiên bản môi trường và tài nguyên sử dụng.

Lượt đo trên GO-MO trả tensor `[4, 2, 100, 16]` và ghi staging bằng tài khoản `gomo`. Cấu hình cho lô thử dùng 1.024 MiB, 1 vCore và giới hạn lệnh Shell 30 giây. Ca ép hết hạn trả mã 124 trong log YARN và giữ staging rỗng. [Kết quả và cách chạy lại M00](./M00/README.md#m0012--đo-và-cấu-hình-launcher).

### M01. Chuẩn bị dữ liệu

[Kết quả khảo sát](./M01/README.md) · [Schema](./M01/schema.json) · [Thống kê](./M01/profile.json) · [Danh mục khả năng đo](./M01/coverage/manifest.json) · [Quy tắc và cách chia tập cho M09](./M01/quality_rules.md)

**Đầu vào** — Traffic CSV và Sensors CSV thuộc bộ dữ liệu GO-MO.

- [x] **M01.1** Thu thập và lập danh sách các tệp nguồn.
- [x] **M01.2** Khảo sát cấu trúc Traffic CSV, trường thời gian và đơn vị đo.
- [x] **M01.3** Khảo sát cấu trúc Sensors CSV và thông tin mô tả cảm biến.
- [x] **M01.4** Thống kê kích thước, số bản ghi, giá trị thiếu và bản ghi trùng lặp.
- [x] **M01.5** Xác định khóa liên kết, kiểm tra tính duy nhất ở Sensors và tỷ lệ khớp với Traffic.
- [x] **M01.6** Lập từ điển dữ liệu, quy ước kiểu dữ liệu và định dạng thời gian.
- [x] **M01.7** Lập hồ sơ độ phủ theo cảm biến, chỉ số và tháng, gồm số mốc dự kiến, số đo hợp lệ, khoảng trống liên tiếp và tỷ lệ số 0. Hồ sơ hỗ trợ metadata có hiệu lực và lưu trạng thái chưa rõ riêng.
- [x] **M01.8** Định nghĩa bảng quy tắc cho `read_error`, từng bit `is_interpolated`, số 0 hợp lệ, chỉ số ngoài khả năng đo và giờ Madrid mơ hồ khi đổi giờ. Chốt phạm vi huấn luyện, xác thực và kiểm thử theo thời gian.

**Đầu ra** — Đặc tả cấu trúc hai nguồn, khóa liên kết, thống kê chất lượng và danh mục khả năng đo theo thời gian cho M09.

**Nghiệm thu phần bổ sung** — Hồ sơ phân biệt số 0 hợp lệ với thiếu quan sát và trường hợp nguồn chưa xác minh khả năng đo tốc độ. Thống kê đối chiếu lại được với CSV và nêu rõ khoảng thời gian được khảo sát.

Manifest đối chiếu 567.864 tổ hợp cảm biến–chỉ số–tháng với CSV 2022–2024. Có 416 cảm biến ghi nhận tốc độ dương đủ điều kiện trong ít nhất một tháng. Danh mục xác định riêng tháng có bằng chứng đo và tháng chưa rõ khả năng đo, kèm cửa sổ dùng để tính độ phủ. [Kết quả nghiệm thu M01](M01/README.md#nghiệm-thu).

### M02. Thu thập dữ liệu giao thông

[Triển khai và kiểm thử M02](./M02/README.md)

**Luồng dữ liệu** — Traffic CSV → Python Batch Generator → Flume SpoolDir → HDFS Raw Traffic.

- [x] **M02.1** Đọc Traffic CSV theo từng phần.
- [x] **M02.2** Chia bản ghi thành các lô theo thời gian.
- [x] **M02.3** Phát lần lượt các lô để giả lập dữ liệu giao thông phát sinh theo thời gian.
- [x] **M02.4** Chuyển từng tệp đã ghi hoàn chỉnh vào thư mục SpoolDir với tên duy nhất.
- [x] **M02.5** Cấu hình Source, Channel và Sink của Flume.
- [x] **M02.6** Ghi dữ liệu vào vùng Raw Traffic theo quy ước phân vùng của M04.
- [x] **M02.7** Đối chiếu số bản ghi và kiểm tra mất dữ liệu hoặc trùng lặp khi chạy lại.
- [x] **M02.8** Đăng ký phân vùng Raw và ghi dấu `_READY` sau khi xác minh lô. Đường dẫn dấu dùng giờ UTC và trỏ tới phân vùng Traffic theo giờ Madrid.
- [ ] **M02.9** Khi kết nối nguồn trực tuyến có thông tin truyền nhận, lưu thời điểm nhận, mã phiên, số thứ tự và số mẫu hợp lệ trên số mẫu dự kiến. Các trường này giúp phân biệt mẫu đến trễ, thiếu gói và phép đo bằng 0.

**Đầu ra** — Các lô dữ liệu giao thông thô trên HDFS, phân vùng Hive tương ứng và dấu `_READY` cho Coordinator.

**Xử lý lỗi và nghiệm thu** — Lô khác nội dung với phân vùng đã công bố bị từ chối. Lô chạy lại giống nội dung được dùng lại. `_READY` xác nhận cả lô đã được tiếp nhận. M09 đối chiếu lịch báo cáo của từng cảm biến để xác định khoảng trống bên trong lô. Với CSV lịch sử, một mốc thiếu được ghi là thiếu quan sát. Bằng chứng mất gói cần thêm thông tin truyền nhận từ nguồn.

### M03. Nhập thông tin cảm biến

[Triển khai và kiểm thử M03](./M03/README.md)

**Luồng dữ liệu** — Sensors CSV → MySQL → Sqoop Import → HDFS Raw Sensors.

- [x] **M03.1** Thiết kế cơ sở dữ liệu và bảng Sensors trong MySQL.
- [x] **M03.2** Nạp Sensors CSV vào MySQL.
- [x] **M03.3** Kiểm tra khóa chính và tính toàn vẹn dữ liệu.
- [x] **M03.4** Cấu hình kết nối từ Sqoop đến MySQL.
- [x] **M03.5** Dùng Sqoop nhập dữ liệu từ MySQL vào HDFS.
- [x] **M03.6** Xác định cách cập nhật khi thông tin cảm biến thay đổi.
- [x] **M03.7** Đối chiếu số bản ghi và tập khóa cảm biến giữa MySQL và HDFS.
- [x] **M03.8** Gắn tham chiếu hồ sơ khả năng đo từ M01 với snapshot đã định danh. Khi nguồn có thời điểm hiệu lực hoặc lịch hoạt động, lưu các trường đó để M09 xác định mẫu nào được kỳ vọng. Nếu nguồn thiếu metadata này, giữ trạng thái chưa xác minh.

**Đầu ra** — Dữ liệu cảm biến trên HDFS theo `sensor_snapshot_id` để M05 nối Traffic và M09 tra cứu ngữ cảnh điểm đo.

**Nghiệm thu** — Một snapshot có tập ID duy nhất và đối chiếu được với bản nhập. Chạy lại cùng snapshot cho cùng định danh và nội dung. Trong lượt khôi phục, phiên bản metadata đi kèm phải khớp thông tin Clean được M07 chốt.

### M04. Lưu trữ dữ liệu thô

[Cấu hình Raw và kết quả kiểm thử M04](./M04/README.md)

**Đầu vào** — Các lô Traffic từ M02 và dữ liệu Sensors từ M03.

- [x] **M04.1** Thiết kế cấu trúc thư mục trên HDFS.
- [x] **M04.2** Chọn trường thời gian và độ chi tiết phân vùng cho Traffic.
- [x] **M04.3** Tổ chức vùng lưu trữ Sensors và quy ước cập nhật.
- [x] **M04.4** Theo dõi số lượng và kích thước tệp để hạn chế tệp quá nhỏ.
- [x] **M04.5** Tạo bảng ngoài trong Hive cho hai nguồn dữ liệu thô.
- [x] **M04.6** Kiểm tra truy vấn theo phân vùng và đối chiếu số bản ghi.

**Cấu trúc HDFS hiện có**

```text
/gomo/
├── raw/
│   ├── traffic/
│   │   └── year=YYYY/
│   │       └── month=MM/
│   │           └── day=DD/
│   │               └── hour=HH/
│   └── sensors/snapshot_id=<id>/
├── clean/
└── results/
```

Raw Traffic được phân vùng theo giờ ghi nhận Madrid trong bản ghi. Chu kỳ xét lịch 15 phút của Oozie dùng lô Raw theo giờ. M09 và M08 áp dụng lại nguyên tắc ghi staging, kiểm tra dữ liệu và công bố sau khi hoàn tất cho các vùng do chính hai module đó phụ trách.

**Đầu ra** — Hai bảng ngoài `gomo_raw.traffic` và `gomo_raw.sensors`.

**Nghiệm thu** — Truy vấn lọc một giờ chỉ đọc đúng phân vùng đó, giữ định dạng cờ nội suy và đọc chính xác các tên cảm biến có dấu phẩy. Đối chiếu số dòng với kết quả tiếp nhận của M02/M03.

### M05. Làm sạch và kết hợp dữ liệu

**Đầu vào** — Phân vùng Raw đã đăng ký và snapshot Sensors được chọn cho lượt chạy.

**Luồng dữ liệu** — Raw Traffic và Raw Sensors → Hive chạy trên Tez → HDFS Clean.

- [x] **M05.1** Làm sạch Traffic, xử lý giá trị thiếu, bản ghi trùng, sai kiểu và giá trị ngoài phạm vi hợp lệ.
- [x] **M05.2** Chuẩn hóa thông tin cảm biến và khóa liên kết trong Sensors.
- [x] **M05.3** Kết hợp Traffic với Sensors. Dùng MapJoin khi bảng Sensors đủ nhỏ để nạp vào bộ nhớ. Thống kê các bản ghi không khớp khóa.
- [x] **M05.4** Ghi kết quả theo phân vùng ở định dạng ORC với cơ chế nén Snappy.
- [x] **M05.5** Ghi bảng chất lượng theo giờ và xác minh số dòng, khóa, snapshot và metadata ORC sau khi ghi.
- [x] **M05.6** Cung cấp kết quả xác minh cho action Verify Clean chạy trước Oozie Decision. Chốt định danh phiên bản Clean, thông tin các phân vùng, snapshot và dấu đối chiếu nội dung cho cùng lượt chạy. M07 ghi `_CLEAN_READY` sau khi hàm xác minh thành công.

**Đầu ra** — `gomo_clean.traffic_enriched`, `gomo_clean.traffic_quality` và thông tin phiên bản đã xác minh. Giữ số 0 hợp lệ, NULL, cờ nguồn và cờ nội suy để M09 quyết định theo từng chỉ số. M10 lấy lưu lượng và độ chiếm dụng từ các phân vùng Clean đã xác minh.

**Nghiệm thu** — Mỗi khóa `(sensor_id, entry_date)` xuất hiện tối đa một lần. Số dòng, mã snapshot và các tệp Clean khớp bảng chất lượng. Verify Clean báo lỗi nếu thiếu phân vùng, sai phiên bản hoặc hỏng tệp. Khi đó workflow dừng trước Decision.

Đã tạo và đọc lại 70.688 bản ghi thuộc bốn phân vùng giờ đã nạp. [Quy tắc, lệnh chạy và kết quả M05](M05/README.md).

### M09. Khôi phục số đo bằng Graph WaveNet

[Cách chạy và kết quả đánh giá M09](./M09/README.md)

**Đầu vào** — Phân vùng Clean đã xác minh, snapshot cảm biến và hồ sơ khả năng đo, cửa sổ theo lưới 15 phút, gói mô hình đã huấn luyện. M07 truyền phạm vi đích và mốc chốt dữ liệu. Các mốc lân cận được dùng làm ngữ cảnh trong phạm vi đã chốt.

**Luồng dữ liệu** — Hive Data Preparation trên Tez → chuẩn hóa theo cảm biến và chỉ số → Graph WaveNet trên PyTorch → kiểm tra và công bố HDFS Recovered Data.

| Nghiệp vụ | Công việc và quy tắc | Kết quả |
|---|---|---|
| **M09.1 · Tạo lưới và phân loại mẫu** | Tạo lưới cho cảm biến được kỳ vọng báo cáo trong giai đoạn đích. Đối chiếu Clean theo ID và thời điểm, xét NULL, cờ lỗi, bit nội suy và khả năng đo theo từng chỉ số. Giữ số 0 hợp lệ với `observed_mask=1`. Gắn lý do cho mẫu thiếu hoặc không đủ điều kiện. | Bảng đầu vào có mặt nạ và danh sách ô được xem xét để khôi phục. |
| **M09.2 · Tạo cửa sổ và chuẩn hóa** | Sắp xếp theo danh sách ID cố định. Tính trung bình và độ lệch chuẩn riêng từng cặp cảm biến–chỉ số từ mẫu hợp lệ trong tập train. Dùng cùng scaler cho xác thực, kiểm thử và suy luận. Giá trị đệm sau chuẩn hóa luôn đi cùng mặt nạ. | Tensor và scaler phiên bản hóa theo thứ tự cảm biến. |
| **M09.3 · Mô hình khôi phục** | Giữ trục thời gian qua tích chập, residual và skip. Căn hai hướng về cùng mốc trước tầng `Conv2d` 1×1. Đầu ra `[B, K, N, T]` dùng lại các mốc trong cửa sổ đầu vào. Mặc định `K=2` cho lưu lượng và độ chiếm dụng. Mô hình học ma trận liên kết thích nghi từ dữ liệu huấn luyện. | Đã có [mã PyTorch](M05/graph_wavenet.py) và [bốn kiểm thử cục bộ](tests/test_graph_wavenet.py). |
| **M09.4 · Huấn luyện và đánh giá ngoại tuyến** | Che chủ động các ô đã quan sát hợp lệ và tính MAE trên đúng ô được che. Kiểm thử theo trục thời gian, gồm lỗ trống 1, 2 và 4 mốc và thiếu đồng thời ở nhiều cảm biến. So sánh với nội suy tuyến tính theo MAE, tỷ lệ khôi phục và độ lệch tổng lưu lượng theo giờ. | Checkpoint, scaler, thứ tự ID, chỉ số đánh giá và phạm vi đủ điều kiện khôi phục. |
| **M09.5 · Chạy khôi phục theo lô** | Nạp đúng checkpoint, scaler và danh sách ID. Dùng ngữ cảnh đã đến trước mốc chốt lô. Hoàn nguyên về đơn vị gốc, chỉ xuất các ô đủ điều kiện thuộc phạm vi đích. Các cửa sổ có thể dùng chung ngữ cảnh, nhưng mỗi khóa đích chỉ thuộc một phân vùng xuất. | Ứng viên khôi phục kèm phiên bản và lý do. |
| **M09.6 · Verify & Publish** | Kiểm tra schema, khóa duy nhất, miền giá trị, phiên bản đầu vào và quyền điền của từng ô. Ghi ORC nén Snappy vào staging, xác minh rồi công bố và ghi `_RECOVERED_READY`. | Bảng số đo khôi phục và manifest để M07 chọn trước Fork. |

**Điều kiện khôi phục** — Chỉ xét chỉ số có bằng chứng được đo, ở mốc được kỳ vọng và có đủ ngữ cảnh nằm trong phạm vi đã kiểm thử. Số đo hợp lệ, kể cả số 0, giữ nguyên giá trị và cờ gốc. Lưu lượng và độ chiếm dụng là phạm vi đầu tiên. Chỉ mở rộng sang tốc độ tại nhóm điểm đo đã xác minh có dữ liệu tốc độ gốc đủ dày.

**Đầu ra** — Bảng ORC đề xuất dưới `/gomo/recovered/`, khóa theo `(sensor_id, entry_date, metric)` trong mỗi phiên bản. Bản ghi lưu `recovered_value`, trạng thái, lý do, `clean_version`, `model_version` và `recovery_id`. Manifest lưu phạm vi đích, các phiên bản Clean dùng làm ngữ cảnh, snapshot cảm biến, scaler, số dòng và checksum. Cờ quan sát gốc tiếp tục lấy từ Clean.

**Xử lý lỗi và nghiệm thu** — Nếu thiếu ngữ cảnh, sai thứ tự ID, sai phiên bản hoặc kiểm tra công bố thất bại, lượt khôi phục trả lỗi hoặc trạng thái bỏ qua theo nguyên nhân. Lượt chạy hợp lệ mà không có ô cần điền trả về trạng thái không có ứng viên. M09 tính lại ứng viên khi lặp cùng đầu vào và đối chiếu với bản đã công bố. Gói Graph WaveNet học trên một nhóm 24 cảm biến GO-MO. Nội suy tuyến tính có MAE thấp hơn trong phép thử ngoại tuyến của nhóm này. [Kết quả theo kịch bản](./M09/runtime/go-mo-model/evaluation.json).

### M10. Dự báo giao thông bằng SparseGWN-STID

[Cách chạy M10](./M10/README.md) · [Sơ đồ điểm nối](./pipeline-go-mo-forecast.html) · [Bộ kiểm thử](./M10/test_m10.py)

**Hai cách gọi mô hình.** Luồng lô dưới đây đọc Clean từ HDFS. Trong luồng Kafka, M15 dựng cửa sổ W3 và gọi [Predictor.predict_at](./M10/inference.py) trực tiếp. G06 có thể công bố kết quả trước khi G07 hoàn tất ghi Hive.

**Đầu vào** — Dấu `_CLEAN_READY` do M07 công bố, các phân vùng `gomo_clean.traffic_enriched` đã xác minh, catalog Clean của M07 và checkpoint `model_du_bao/best_model.pt`. M10 dùng mốc gần nhất trong giờ đích có đủ cả hai số đo cho ít nhất một cảm biến thuộc checkpoint.

**Luồng dữ liệu** — M05 Clean → M07 Verify Clean → M10 chọn 12 mốc cách nhau 15 phút → SparseGWN-STID trên PyTorch → kiểm tra và công bố HDFS Forecast.

| Nghiệp vụ | Công việc và quy tắc | Kết quả |
|---|---|---|
| **M10.1 · Xác minh nguồn Clean** | Kiểm tra phiên bản manifest, số byte, SHA-256 và số dòng ORC. Nếu cửa sổ cần giờ trước, chọn qua catalog M07 các phân vùng cùng snapshot và phiên bản metadata đã công bố trước hoặc tại thời điểm xuất hiện của marker đích. | Danh sách phân vùng Clean có thể truy vết theo phiên bản. |
| **M10.2 · Tạo cửa sổ và chuẩn hóa** | Xếp 12 mốc theo thứ tự ID trong checkpoint. Che mốc thiếu một trong hai số đo. Chuẩn hóa từng chỉ số bằng trung bình và độ lệch chuẩn có sẵn trong checkpoint. | Cửa sổ đầu vào, mặt nạ và thống kê độ phủ. |
| **M10.3 · Suy luận theo lô** | Nạp trọng số, đồ thị và đặc trưng cảm biến từ `best_model.pt`. SparseGWN-STID kết hợp lịch sử với quan hệ giữa các cảm biến để dự báo 12 mốc từ +15 phút đến +3 giờ. Hoàn nguyên hai giá trị về đơn vị gốc. | Dự báo lưu lượng xe và độ chiếm dụng theo cảm biến và mốc đích. |
| **M10.4 · Kiểm tra và công bố** | Kiểm tra cấu trúc, khóa, mốc dự báo và miền giá trị. Ghi ORC Snappy và manifest, đăng ký phân vùng Hive theo `forecast_id`, rồi ghi `_FORECAST_READY`. | Bảng Hive và marker công bố có checksum. |
| **M10.5 · Chạy lại theo phiên bản** | Dùng lại ORC của cùng `forecast_id`. Nếu Hive lỗi sau khi ghi ORC, xác minh lại dữ liệu và hoàn tất đăng ký cùng marker trong lượt chạy lại. | Một phiên dự báo có thể được công bố lại sau gián đoạn. |

**Đầu ra** — `gomo_forecast.traffic_predictions` trỏ tới ORC Snappy dưới `/gomo/forecast/forecast_id=<sha256>/data/`. Mỗi dòng gồm mã cảm biến, mốc chốt, mốc dự báo, số phút dự báo trước, lưu lượng (xe/giờ) và độ chiếm dụng (%). Một lượt với checkpoint hiện có tạo **53.268 dòng** cho 4.439 cảm biến. Manifest ghi các phiên bản Clean, SHA-256 của checkpoint, độ phủ cửa sổ và checksum ORC.

**Xử lý lỗi và nghiệm thu** — Lô báo lỗi khi dữ liệu Clean sai checksum, giờ đích có 0 cảm biến thuộc checkpoint ghi đủ hai số đo hoặc lưới giờ Madrid có mốc mơ hồ hay không tồn tại. Ca đối chiếu cho kết quả khớp notebook trên toàn bộ 53.268 dòng. Ngày 12/12/2026, [kiểm thử trên cụm](tests/check_m07_forecast.py) xác minh M07 gọi M10 ngay sau Verify Clean. Hive trả đủ 4.439 cảm biến ở cả 12 chân trời. Trong vùng thử riêng, khi đăng ký Hive lỗi, M10 chưa ghi `_FORECAST_READY`. Lượt sau dùng lại đúng ORC và `forecast_id`. [Kết quả trên máy GO-MO](tests/runtime/m07_m10/acceptance.json)

### M06. Phân tích dữ liệu

**Đầu vào** — Phiên bản Clean đã xác minh và bảng Recovered Data nếu Plan Analytics chọn. Hai nhánh chạy trên Tez. Oozie Join chờ cả hai nhánh hoàn thành trước bước kiểm tra kết quả.

#### Bộ đầu vào chung của Hive và Pig

- [x] **M06.1** Dựng bộ ORC dùng chung theo `run_id` từ các phiên bản M07 đã chốt. Hive và Pig cùng nhận một manifest, cùng phạm vi giờ và cùng quy tắc chọn giá trị.
- [x] **M06.2** Ghép Clean và Recovered Data theo ID, mốc đo và chỉ số. Ưu tiên quan sát hợp lệ, kể cả số 0. Chỉ bổ sung số ước tính đã duyệt tại các ô được phép điền. Khi bổ sung một mốc hoàn toàn thiếu, phải có bằng chứng mốc thuộc lưới báo cáo kỳ vọng. Kiểm tra khóa duy nhất và giữ cờ nguồn.
- [x] **M06.3** Mỗi chỉ tiêu ghi phạm vi tính, số quan sát gốc, số đã nội suy từ nguồn, số đã khôi phục bằng mô hình và số còn thiếu khi phù hợp. Chạy một phép tổng hợp lưu lượng theo giờ bằng cả HiveQL và Pig với cùng quy tắc lọc để đối chiếu.

#### M06.A. Hive Analytics

- [x] **M06.A1** Tổng hợp lưu lượng giao thông theo giờ.
- [x] **M06.A2** Tổng hợp lưu lượng giao thông theo ngày.
- [x] **M06.A3** Xác định khung giờ cao điểm.
- [x] **M06.A4** So sánh lưu lượng giữa các vị trí.
- [x] **M06.A5** Xếp hạng các vị trí có lưu lượng lớn.
- [x] **M06.A6** Báo cáo độ phủ và tỷ trọng số đo khôi phục trong tổng lưu lượng. Với chỉ tiêu tính lượt xe qua điểm đo, giữ quy tắc quy đổi từ lưu lượng xe/giờ về khung đo tương ứng. Gắn phạm vi giờ đã công bố vào các tổng theo ngày chưa đủ cửa sổ.

Hive trên Tez đã tạo và đọc lại năm bảng ORC Snappy từ 70.688 mẫu của 4.418 cảm biến trong bốn giờ đã có của ngày 01/01/2022. [Cách tính và kết quả M06.A](M06/hive/README.md).

#### M06.B. Pig Analytics

- [x] **M06.B1** Phân nhóm bản ghi theo cảm biến.
- [x] **M06.B2** Phân tích biến động giao thông theo thời gian.
- [x] **M06.B3** Phát hiện bản ghi bất thường.
- [x] **M06.B4** Phân loại mức độ giao thông theo tiêu chí đã xác định.
- [x] **M06.B5** Xác định các giai đoạn có dấu hiệu ùn tắc nếu dữ liệu có chỉ số phù hợp.
- [x] **M06.B6** Đưa nguồn số đo vào kết quả biến động và phân loại. Giữ điều kiện đo gốc của chỉ tiêu ùn tắc hiện hành. Nếu bổ sung chỉ tiêu dựa trên số ước tính, công bố rõ tiêu chí và nguồn số đo trong đầu ra của chỉ tiêu đó.

Pig trên Tez đã phân tích 70.688 mẫu từ HDFS Clean và kiểm tra đủ năm đầu ra TSV. [Tiêu chí, lệnh chạy và kết quả M06.B](M06/pig/README.md).

**Đầu ra** — Bộ dữ liệu dùng chung theo lượt chạy, hai nhóm kết quả Hive/Pig và thống kê về số đo đã sử dụng.

**Nghiệm thu phần bổ sung** — Cả hai nhánh đọc cùng manifest. Ca tắt khôi phục tái lập chỉ tiêu của luồng gốc cho cùng đầu vào. Ca có khôi phục giữ nguyên số đo hợp lệ, không nhân đôi dòng khi ghép và đối chiếu được chỉ tiêu chung theo giờ.

### M07. Điều phối quy trình

**Đầu vào** — Dấu `_READY`, phiên bản workflow, phạm vi giờ/ngày, snapshot cảm biến, cấu hình bật khôi phục và phiên bản mô hình khi bật.

| Cơ chế | Thời điểm hoạt động | Nhiệm vụ |
|---|---|---|
| Flume SpoolDir | Khi có tệp mới hoàn chỉnh | Chuyển dữ liệu Traffic lên HDFS |
| Sqoop Import | Khi cần cập nhật Sensors | Đồng bộ dữ liệu cảm biến từ MySQL |
| Oozie Coordinator | Xét lịch mỗi 15 phút và chờ giờ Raw đã công bố | Kích hoạt workflow theo giờ đã đóng |
| Verify Clean và Oozie Decision | Sau khi Clean được ghi | Xác minh Clean rồi chọn chạy khôi phục hoặc đi thẳng tới Plan Analytics |
| Oozie Sub-workflow | Khi khôi phục được bật và đủ ngữ cảnh | Gọi Hive2 Action, Shell Action chạy PyTorch và Verify & Publish |
| Shell Action dự báo | Ngay sau Verify Clean, trước Decision M09 | Truyền `_CLEAN_READY`, phiên bản Clean và checkpoint cho M10, lưu kết quả vào `forecast.json` |
| Plan Analytics và Fork | Sau khi đã có kết quả hoặc quyết định dùng Clean | Chốt phiên bản chung, dựng đầu vào M06 rồi khởi chạy Hive và Pig |

- [x] **M07.1** Cấu hình Coordinator chạy mỗi 15 phút và xác định khoảng dữ liệu cần xử lý cho từng lần chạy.
- [x] **M07.2** Cấu hình Sqoop Action để cập nhật Sensors khi cần.
- [x] **M07.3** Cấu hình Hive Action thực hiện bước làm sạch và kết hợp của M05.
- [x] **M07.4** Dùng Fork để khởi chạy song song hai nhánh phân tích.
- [x] **M07.5** Gọi Hive Action cho M06.A.
- [x] **M07.6** Gọi Pig Action cho M06.B.
- [x] **M07.7** Dùng Join để chờ hai nhánh hoàn thành.
- [x] **M07.8** Thiết lập xử lý lỗi, ghi nhật ký và chạy lại theo khoảng dữ liệu.
- [x] **M07.9** Thêm action Verify Clean trước Decision. Gọi hàm kiểm tra của M05, công bố `_CLEAN_READY` và xác định danh sách phân vùng ngữ cảnh đã xác minh. Nếu Clean đích lỗi thì dừng workflow.
- [x] **M07.10** Thêm Decision và sub-workflow khôi phục. Truyền phạm vi đích, danh sách phiên bản Clean, snapshot, phiên bản mô hình và mốc chốt dữ liệu cho M09. Tác vụ con dùng giới hạn thời gian chạy được cấu hình cho nhánh khôi phục.
- [x] **M07.11** Định nghĩa rõ hai đường về Plan Analytics. Đường `OK` yêu cầu child workflow hoàn tất và kiểm tra `_RECOVERED_READY` khớp lượt chạy. Đường bỏ qua hoặc lỗi dùng Clean đã xác minh và ghi lý do. Ca không có ô đủ điều kiện trả về trạng thái riêng để chốt Clean.
- [x] **M07.12** Chốt manifest đầu vào theo `run_id` trước Fork và gọi M06 dựng ORC chung. Manifest ghi phạm vi giờ của **toàn bộ lần phân tích**, gồm cả các giờ đã có trước đó khi tổng hợp theo ngày. Mỗi giờ ghi phiên bản Clean, dữ liệu khôi phục được chọn nếu có và lý do khi chỉ dùng Clean.
- [x] **M07.13** Xử lý chạy lại theo phiên bản. Lượt chạy trùng cùng cửa sổ, snapshot và cấu hình đã công bố có thể dùng lại biên nhận. Khi thay đổi đầu vào, chính sách khôi phục hoặc mô hình, chạy phiên bản mới có định danh riêng. Lượt đã chốt Clean dự phòng giữ nguyên manifest nếu một tác vụ con kết thúc muộn.
- [x] **M07.14** [Shell Action `forecast-m10`](M07/workflow.xml) nhận marker và phiên bản từ `verify-clean`. [M07](M07/forecast.py) kiểm tra SHA-256 của checkpoint, gọi M10 và ghi `forecast_id` cùng đường dẫn `_FORECAST_READY` vào dữ liệu action và `forecast.json` của workflow.

**Đầu ra** — Coordinator, workflow cha/con, manifest đầu vào của Hive/Pig, trạng thái action và biên nhận công bố theo lượt chạy.

**Nghiệm thu phần bổ sung** — Kiểm tra đường khôi phục thành công, khôi phục tắt, thiếu ngữ cảnh, lỗi hoặc hết thời gian ở tác vụ con và Clean lỗi. Fork chỉ mở sau khi có đầu vào hợp lệ. Khi phiên bản dữ liệu khôi phục sai hoặc kết quả đến muộn, cả hai tác vụ dùng cùng manifest đã chốt. Lỗi phân tích vẫn đi theo nhánh lỗi của workflow gốc.

Coordinator đã kích hoạt workflow từ dấu hoàn tất M02. Lượt thành công chạy Sqoop, Hive2 và Pig qua Fork/Join rồi ghi bản lưu M08. Lỗi trong Pig đưa workflow vào trạng thái `KILLED` trước bước lưu. [Vận hành và kết quả M07](M07/README.md).

### M08. Lưu trữ và kiểm tra kết quả

**Đầu vào** — Hai đầu ra Hive/Pig sau Join, manifest của Plan Analytics và các tập Clean hoặc Recovered Data được manifest tham chiếu.

- [x] **M08.1** Thiết kế thư mục kết quả theo công cụ và bài toán.
- [x] **M08.2** Lưu kết quả Hive Analytics.
- [x] **M08.3** Lưu kết quả Pig Analytics.
- [x] **M08.4** Phân biệt kết quả theo từng lần chạy và quy định cách xử lý khi chạy lại.
- [x] **M08.5** Kiểm tra đủ đầu ra từ hai nhánh và đối chiếu kết quả với dữ liệu sạch.
- [x] **M08.6** Chuẩn bị dữ liệu phục vụ báo cáo và demo.
- [x] **M08.7** Đối chiếu từng đầu ra với đúng manifest. Kiểm tra các khóa, phạm vi giờ, phiên bản đầu vào và tỷ lệ khôi phục. Đối chiếu số dòng theo loại nguồn quan sát gốc, nội suy của nguồn và khôi phục bởi mô hình. Kiểm tra tổng theo cùng quy tắc đơn vị và chất lượng của M06.
- [x] **M08.8** Lưu manifest đầu vào cùng bản lưu, phiên bản mô hình, trạng thái khôi phục, tỷ lệ được điền và checksum đầu ra. Tiếp tục công bố qua staging rồi đổi tên HDFS sau khi xác minh.
- [x] **M08.9** Mở rộng kiểm thử phục hồi công bố. Sau khi lỗi giữa chừng, dùng lại dữ liệu và bản lưu đã xác minh của cùng lượt chạy nếu checksum khớp. Nếu tham chiếu hoặc checksum thay đổi, báo lỗi đối chiếu.

**Cấu trúc thư mục kết quả đề xuất**

```text
/gomo/results/
├── hive/
│   ├── hourly_traffic/
│   ├── daily_traffic/
│   ├── peak_hours/
│   ├── location_comparison/
│   └── top_locations/
├── pig/
│   └── year=YYYY/month=MM/day=DD/run_id=<id>/
│       ├── sensor_groups/
│       ├── traffic_variation/
│       ├── anomalies/
│       ├── traffic_levels/
│       └── congestion/
└── archive/
    └── year=YYYY/month=MM/day=DD/run_id=<archive_id>/
        ├── hive/
        ├── pig/
        ├── report/
        └── manifest.json
```

**Đầu ra** — Kết quả có thể tra cứu theo bài toán và lần chạy để phục vụ kiểm chứng, báo cáo và demo.

**Nghiệm thu phần bổ sung** — Có một bản lưu thành công từ Clean và một bản lưu thành công có số đo khôi phục. Từ manifest truy vết được bộ ORC Hive/Pig đã đọc. Ca công bố bị gián đoạn phục hồi đúng cùng lượt, còn ca sai checksum bị từ chối.

Bản lưu `m08_20220101_v1` đã đối chiếu 10 đầu ra với 70.688 mẫu Clean của bốn giờ ngày 01/01/2022. [Quy ước lưu, kết quả kiểm tra và bộ dữ liệu demo](M08/README.md).

### M11. Thống kê và hiển thị dự báo

[Cách chạy M11](./M11/README.md) · [Tiếp nhận dữ liệu](./M11/realtime.py) · [Giao dịch SQLite](./M11/store.py)

- [x] **M11.1** Đọc `minute-ready` của M02 và `_FORECAST_READY` của M10 qua hai luồng độc lập. Lưu từng phút và từng lượt dự báo bằng giao dịch SQLite. Dashboard và API đọc toàn mạng hoặc một cảm biến.
- [x] **M11.2** Cho phép chọn nguồn HDFS hoặc Kafka theo luồng. G03 chốt lô phút cho `apply_minute()`. G06 tập hợp đủ bản dự báo cho `apply_forecast()`. Bổ sung thông tin nguồn và phiên bản để đọc lại cùng dữ liệu qua HDFS không làm tăng tổng.
- [x] **M11.3** Mở rộng truy vấn 15 phút hiện có sang W1. Hiển thị thời gian đo, thời gian công bố, độ phủ và tuổi bản dự báo. Khi M08 có kết quả, đối chiếu các chỉ tiêu cùng đơn vị, khoảng giờ, nguồn và quy tắc chất lượng. Hiển thị riêng số trực tiếp và số đã xác minh, tránh cộng hai lần cùng một khoảng.

### M12. Hạ tầng Kafka

[M00 cấp môi trường](M00/kafka/setup.sh). [M12](M12/README.md) dùng một broker KRaft và ba partition cho mỗi topic. Raw, Clean và Forecast lưu tối đa theo mốc 24 giờ, dữ liệu 15 phút và DLQ theo mốc 72 giờ. Giới hạn dung lượng từng partition có thể làm ngắn lịch sử đọc bù. Một broker chưa có dự phòng khi máy chủ ngừng hoạt động.

<a id="consumer-groups"></a>

#### Bảy Consumer Group

Một nhóm có tiến độ đọc riêng trên từng partition. Hai nhóm đăng ký cùng topic đều nhận toàn bộ luồng. Bên trong mỗi nhóm, các worker chia nhau các partition. Khởi đầu với một consumer mỗi nhóm trên WSL2. Khi tăng worker, chuyển cả trạng thái cửa sổ theo partition được phân công lại.

| Nhóm và module | `group.id` | Topic đọc | Xử lý và nơi nhận |
|---|---|---|---|
| G01 · M16 | `gomo-raw-archive` | `gomo.traffic.raw` | Lưu nguồn trên HDFS, chuẩn bị lô giờ cho M02. |
| G02 · M14 | `gomo-cleaning` | `gomo.traffic.raw` | Kiểm tra, loại trùng và phát `gomo.traffic.clean`. |
| G03 · M14 | `gomo-statistics` | `gomo.traffic.clean` | Chốt thống kê W1 vào SQLite cho M11. |
| G04 · M14 | `gomo-aggregation` | `gomo.traffic.clean` | Tổng hợp W2 hoặc giữ nguyên mốc lịch sử 15 phút, phát `gomo.traffic.15m`. |
| G05 · M15 | `gomo-inference` | `gomo.traffic.15m` | Ghép W3 toàn mạng, gọi M10 và phát `gomo.forecast`. |
| G06 · M16 | `gomo-forecast-serving` | `gomo.forecast` | Kiểm tra đủ một lượt, ghi SQLite cho M11. |
| G07 · M16 | `gomo-forecast-archive` | `gomo.forecast` | Xác minh và lưu ORC, manifest, phân vùng Hive và dấu hoàn tất. |

### M13. Phát số đo và phát lại lịch sử

[Lệnh chạy và schema](M13/README.md) · [Kiểm thử trên Kafka](tests/check_m13.py). M11 xem trước dữ liệu qua tệp JSON của producer. G03 và G04 xử lý các cờ `w1_eligible` và `w2_mode` trong M14.

- [x] **M13.1** Chuyển số đo từ cảm biến, trình mô phỏng hoặc CSV thành sự kiện có `schema_version`, `stream_id`, `event_id`, `sensor_id`, `event_time`, `ingested_at`, `interval_min`, số đo, đơn vị và cờ chất lượng. Dùng `sensor_id` làm khóa phân vùng. Ghi thời gian có múi giờ, xử lý theo thời điểm đo và quy đổi sang Madrid khi lập báo cáo.
- [x] **M13.2** Sắp CSV lịch sử theo thời gian trước khi phát vì tệp gốc nhóm theo cảm biến. Đánh dấu nguồn 15 phút để G04 bỏ qua phép tổng hợp lần hai. M11 hiển thị đúng độ phân giải nguồn. Chỉ tính W1 theo phút khi có số đo phút.
- [x] **M13.3** Dùng ID trong checkpoint cho demo dự báo. [Simulator M02](./M02/simulate_sensors.py) bắt đầu từ 800001, ngoài danh sách ID hiện tại. Tách luồng mô phỏng và luồng lịch sử bằng `stream_id`. Duy trì khả năng phát nhanh mà vẫn giữ thời điểm đo gốc.

### M14. Làm sạch và tổng hợp theo thời gian đo

[Hướng dẫn M14](M14/README.md) · [Kiểm thử trên Kafka](tests/check_m14.py). G02 làm sạch và cách ly xung đột, G03 chốt phút vào SQLite của M11, G04 xuất W2. W3 thuộc M15.

G02 kiểm tra schema, ID, miền giá trị, cờ lỗi và nội suy. Giữ số 0 hợp lệ, đánh dấu từng chỉ số thiếu và ghi lý do loại. Dùng khóa `(stream_id, sensor_id, event_time, interval_min)` để nhận biết bản gửi lại. Cách ly bản xung đột cùng phiên bản trong `gomo.dlq`. G03 áp dụng quy tắc quan sát của M11. G04 giữ quy tắc đơn vị và nhãn thời gian tương thích với dữ liệu huấn luyện.

<a id="windows"></a>

#### Ba cửa sổ thời gian

| Cửa sổ | Nơi giữ trạng thái | Phạm vi và bước dịch | Ví dụ và đầu ra |
|---|---|---|---|
| **W1 · Trượt** | M14/G03, SQLite của M11 | Theo cảm biến và luồng, dài 5, 15, 30 hoặc 60 phút, dịch 1 phút | Lúc 10:04, trung bình 5 phút dùng 10:00–10:04. Lúc 10:05 bỏ 10:00, thêm 10:05. Mỗi chỉ số có số mẫu hợp lệ riêng. |
| **W2 · Cố định, không chồng lấn** | M14/G04 | Từng cảm biến, 15 phút, dịch 15 phút | Khoảng `[10:00, 10:15)` gồm 10:00–10:14. Phát một bản ghi nhãn 10:00 kèm số mẫu hợp lệ và độ phủ. |
| **W3 · Trượt toàn mạng** | M15/G05 | 12 mốc liên tiếp cách 15 phút, dịch 1 mốc | Từ 07:15–10:00 dịch sang 07:30–10:15. Giữ 11 ma trận cũ, thêm một ma trận mới rồi gọi M10 một lần. |

**Chốt cửa sổ.** Tổng hợp các giá trị lưu lượng dạng xe/giờ bằng trung bình các mẫu hợp lệ. Nếu nguồn đếm số xe, quy đổi theo thời lượng quan sát trước khi so sánh. Với dữ liệu đủ, đối chiếu kết quả làm tròn với M02. Ghi cả số mẫu kỳ vọng và số thực nhận. Ngưỡng độ phủ và thời gian chờ bản ghi muộn cần được hiệu chỉnh khi thử tải.

**Đọc đúng mốc dự báo.** Theo quy ước M02, nhãn 10:00 là đầu khoảng. W2 chỉ chốt sau 10:15 và khoảng chờ nếu có. M10 tính đích đầu tiên bằng nhãn 10:00 cộng 15 phút. Khi dashboard nhận kết quả, đích 10:15 có thể đã qua. M11 phải phân biệt `forecast_origin`, `target_time` và `published_at`, chỉ xếp các đích còn ở tương lai vào phần dự báo sắp tới.

### M15. Dự báo trên cửa sổ toàn mạng

1. **Khởi tạo.** Nạp một lần `model_du_bao/best_model.pt`. Có thể lấy trước 11 mốc từ Kafka hoặc Clean đã xác minh, cùng nguồn, phiên bản metadata và liền kề mốc mới. Nếu chưa có lịch sử phù hợp, hiển thị tiến độ tích lũy W3.
2. **Đồng bộ.** Một consumer G05 đọc mọi partition. Gom theo luồng và thời điểm, chốt khi nhận đủ hoặc hết thời gian chờ đã cấu hình. Khi phát lại, dùng tiến độ thời gian của nguồn và tín hiệu kết thúc dữ liệu. Không coi một partition hoàn tất là toàn mạng đã đủ.
3. **Dựng tensor.** Xếp ID theo `predictor.sensor_ids`. Giữ đủ lưới 15 phút kể cả khi mất một mốc. Đặt NaN cho ô thiếu để M10 tạo mặt nạ. ID ngoài checkpoint vẫn được thống kê riêng. Nếu độ phủ dưới ngưỡng, ghi lý do và dừng lượt đó. Giữ kiểm tra mốc giờ Madrid mơ hồ của [M10](./M10/inputs.py).
4. **Suy luận.** Gọi `predict_at(values, origin)` với tensor `12 × 4.439 × 2` gồm lưu lượng và độ chiếm dụng. Mô hình cần đủ trục cảm biến để sử dụng đồ thị. Nếu cần chạy song song, phân công theo các cửa sổ toàn mạng hoàn chỉnh.
5. **Phát kết quả.** Chia 53.268 dòng thành các phần có `forecast_id`, `part_index`, `part_count` và checksum. Kèm manifest ghi luồng, mốc chốt, phiên bản đầu vào, checkpoint, độ phủ và số dòng kỳ vọng. G06 và G07 kiểm tra đủ các phần, 4.439 ID và 12 chân trời trước khi công bố độc lập.

### M16. Lưu trữ và chuyển kết quả cho M11

[Hướng dẫn và định dạng dự báo](M16/README.md) · [Kiểm thử tích hợp](tests/check_m16.py). G01 dùng danh sách cảm biến khai báo để chốt giờ. G06 và G07 đã nhận hai lượt dự báo trực tiếp từ [G05](M15/README.md).

- [x] **G01 · Lưu nguồn.** Lưu nguyên sự kiện theo luồng, ngày và giờ trong vùng riêng trên HDFS. Với dữ liệu phút, tổng hợp lại từ nguồn theo quy tắc W2 để tạo lô có mốc 15 phút. Với CSV 15 phút, giữ nguyên độ phân giải. Chỉ chuyển lô giờ hoàn tất qua M02 Flume vào M04. M03 cấp snapshot Sensors cho M05. Tránh để hai đường nạp cùng ghi một phân vùng.
- [x] **G06 · Phục vụ.** Ghi các phần dự báo vào vùng tạm bền vững. Công bố trọn lượt bằng giao dịch SQLite sau kiểm tra. Nếu thiếu phần, dashboard giữ bản hoàn chỉnh gần nhất và ghi trạng thái chờ.
- [x] **G07 · Lưu dự báo.** Ghi ORC và manifest, xác minh phân vùng Hive rồi công bố `_FORECAST_READY`. Ghi rõ nguồn stream và phiên bản cửa sổ trong manifest. Mở rộng bộ đọc khi thay đổi schema, giữ tương thích với các manifest lô M10.

### M17. Giám sát và phục hồi

[Cách chạy M17](M17/README.md) · [Kiểm thử phục hồi](tests/check_m17.py) · [Kết quả sau khi đọc bù](tests/runtime/m17/m17_cd80c90b6d63/final.json)

- [x] Theo dõi số bản ghi chưa đọc theo nhóm và partition, tuổi sự kiện, tỷ lệ lỗi, độ phủ, thời gian chờ W2/W3, thời gian suy luận và độ trễ đến M11. Đo riêng độ trễ lưu HDFS. Khi phát lại lịch sử, tính độ trễ vận hành từ lúc phát, tránh trừ trực tiếp thời gian đo lịch sử.
- [x] Lưu trạng thái cửa sổ, định danh đã xử lý và vị trí đọc theo partition trước khi xác nhận offset. Khi khởi động lại, khôi phục trạng thái rồi phát lại phần còn thiếu. Với thao tác ghi ngoài Kafka, dùng khóa duy nhất và giao dịch để lần thử lại không cộng trùng.
- [x] Ghi nhận bản đến sau khi chốt để đối chiếu theo lô. Nếu cần hiệu chỉnh, tạo phiên bản mới liên kết bản trước. Cảnh báo khi Kafka sắp hết thời hạn lưu dữ liệu chưa đọc.

## 3. Dữ liệu bàn giao giữa các module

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

## 4. Thứ tự triển khai phần mở rộng

| Giai đoạn | Module | Mốc hoàn thành |
|---|---|---|
| 1. Chốt dữ liệu đầu vào | M01, M03, M05 | Có hồ sơ khả năng đo, phiên bản Clean và phạm vi giờ thực sự có dữ liệu. |
| 2. Chạy khôi phục độc lập | M00, M09 | Chuẩn bị được lưới, mặt nạ và scaler. Chạy kiểm thử che mẫu, so sánh với nội suy tuyến tính và tạo bản ORC thử có manifest. |
| 3. Tích hợp đầu vào phân tích | M06, M08 | Cả Hive và Pig đọc một bộ ORC theo manifest. Đối chiếu được chỉ tiêu chung và xuất bản lưu cho cả hai chế độ. |
| 4. Tích hợp Oozie | M07, M05, M09 | Verify Clean chạy trước Decision. Nhánh `OK` và nhánh lỗi đều về Plan Analytics theo đúng điều kiện. Có bản ghi lý do khi dùng Clean dự phòng. |
| 5. Kiểm thử toàn luồng | M02–M09 | Nạp một lô mới đến khi có HDFS Results, kiểm tra chạy lại và đo thời gian từng action. Lưu ID workflow, log YARN và manifest làm minh chứng. |
| 6. Nghiệm thu M10 trên cụm | M00, M05, M10 | Chạy M10 độc lập với một marker Clean đã xác minh. Đọc được 53.268 dòng từ Hive và đối chiếu manifest, checksum, độ phủ và `_FORECAST_READY`. |
| 7. Tích hợp nhánh dự báo | M07, M10 | Shell Action gọi M10 sau Verify Clean. Xác minh kết quả dự báo và thử chạy lại cùng `forecast_id` khi công bố bị gián đoạn. |
| 8. Phát dữ liệu song song | M12, M13, M16 | G01 lưu dữ liệu gốc trong khi G02 đọc cùng nguồn. Theo dõi tiến độ bằng M17. |
| 9. Thống kê và tổng hợp | M14, M11 | G03 cập nhật W1, G04 chốt W2. Kiểm tra cả nguồn phút và nguồn 15 phút. |
| 10. Dự báo trực tiếp | M15, M10, M16, M11 | G05 dựng W3, G06 hiển thị và G07 lưu độc lập. |
| 11. Đối chiếu và phục hồi | M08, M11, M17 | Đo độ trễ, đối chiếu cùng phạm vi và kiểm tra chạy lại sau sự cố. |

Các bước 8–11 có thể triển khai độc lập với bước 7 vì M15 gọi trực tiếp bộ suy luận của M10.

### Các ca nghiệm thu đầu cuối

| Ca | Kết quả quan sát được |
|---|---|
| Clean hợp lệ, khôi phục tắt | Plan Analytics chốt Clean, Hive/Pig hoàn thành và bản lưu khớp kết quả gốc trên cùng phạm vi. |
| Clean hợp lệ, khôi phục thành công | `_RECOVERED_READY` khớp phiên bản. Plan Analytics chốt cùng một đầu vào cho Hive/Pig. Bản lưu ghi được phần quan sát và phần ước tính. |
| Không đủ ngữ cảnh hoặc không có ô đủ điều kiện | Plan Analytics chọn Clean và ghi đúng lý do. Hai tác vụ phân tích tiếp tục theo luồng gốc. |
| Nhánh khôi phục lỗi, hết thời gian hoặc sai phiên bản | Lượt chạy dùng Clean đã xác minh. Kết quả khôi phục cũ hoặc đến sau thời điểm chốt không được đưa vào manifest của lượt này. |
| Verify Clean lỗi | Workflow dừng trước Decision và ghi phân vùng hoặc kiểm tra bị lỗi. |
| Hive hoặc Pig lỗi | Join chưa mở và bản lưu của lượt phân tích đó chưa được công bố. |
| Chạy lại sau gián đoạn lúc công bố | Kết quả cùng định danh được xác minh trước khi dùng lại. Số dòng, manifest và checksum giữ nhất quán. |
| Clean hợp lệ, M10 được gọi sau Verify Clean (nghiệm thu trên cụm) | Phân vùng Hive và `_FORECAST_READY` cùng tham chiếu một `forecast_id`. Mỗi cảm biến có đủ 12 mốc tương lai và hai chỉ số dự báo. |
| Hive lỗi sau khi M10 ghi ORC (nghiệm thu trên cụm) | Lượt lỗi chưa có `_FORECAST_READY`. Lượt chạy lại dùng ORC của cùng `forecast_id`, đăng ký Hive và hoàn tất marker. |

<a id="kafka-tests"></a>

### Nghiệm thu Kafka và kiến trúc Lambda

Đã kiểm thử riêng [hạ tầng M12](M12/smoke.py) với bảy nhóm tạm và [M13](tests/check_m13.py) với 66.750 sự kiện trên topic thử. M14 đã kiểm thử luồng phút và nguồn lịch sử. [G05–G07](tests/check_m15.py) đã thử 12 mốc Clean và một mốc mô phỏng bổ sung, tạo hai lượt khớp M10.

| Ca thử | Tiêu chí đạt |
|---|---|
| Đã đạt · Tạm dừng G01 và G07 | G03 vẫn cập nhật. G06 vẫn công bố dự báo mới. Khi nối lại trong thời hạn lưu, hai nhóm lưu trữ đọc bù đủ dữ liệu. |
| Đã đạt · Phát 15 phút đủ 4.439 cảm biến, sau đó gửi lại một phần | 66.585 khóa phút duy nhất. W1 không cộng trùng, W2 tạo đúng 4.439 khóa cảm biến cho một mốc. |
| Phát lại cùng 13 mốc Clean 15 phút | W2 không tổng hợp lần hai. W3 tạo hai cửa sổ liên tiếp, chung 11 mốc. So sánh tensor, mặt nạ và dự báo với M10 trên cùng đầu vào và checkpoint. |
| Thiếu một cảm biến hoặc một mốc, có bản đến muộn | Giữ đúng trục ID và lưới thời gian. Báo độ phủ, chờ hoặc bỏ lượt theo cấu hình. Không ghi đè im lặng bản đã chốt. |
| Dừng G05 giữa cửa sổ, dừng G06 khi mới nhận một phần | Sau khởi động lại có đủ lịch sử, mỗi phiên chỉ xuất hiện một lần. M11 không hiển thị lượt thiếu dòng. |
| Đối chiếu một giờ đã xác minh | So sánh thống kê M11 với M08 trên cùng tập quan sát và quy tắc. Tách chênh lệch do dữ liệu muộn, nội suy hoặc khôi phục M09. |
