# Phân rã kiến trúc pipeline GO-MO

Kiến trúc cập nhật gồm **1 module hạ tầng và 11 module nghiệp vụ**. M01–M08 tiếp tục dùng mã hiện có. **M09** phụ trách chuẩn bị dữ liệu cho mô hình, khôi phục số đo đã thiếu và công bố kết quả. M07 điều phối nhánh này sau khi xác minh Clean, rồi chốt bộ đầu vào chung trước khi Fork Hive/Pig. M08 kiểm tra và lưu kết quả theo đúng đầu vào đã chốt. **M10** dự báo lưu lượng và độ chiếm dụng trong 3 giờ tới từ Clean đã xác minh. **M11** thống kê trực tiếp số đo theo lô phút và đầu ra dự báo sau khi từng nguồn công bố tệp đã hoàn tất.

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
| **M11** | **Thống kê giao thông trực tiếp** | **Python, HDFS, SQLite** | **Dashboard và API cho toàn mạng và từng cảm biến** | Tiếp nhận lô phút M02 và bản công bố M10. [Cách chạy](M11/README.md) |
| M06 | Phân tích dữ liệu | Hive, Pig, Tez | ORC theo lượt chạy, manifest, kết quả và độ phủ | Dùng Clean đã xác minh và số khôi phục được chọn theo manifest. |
| M07 | Điều phối quy trình | Oozie | Coordinator, workflow, manifest đầu vào và trạng thái action | Mã workflow có Verify Clean, Decision và sub-workflow M09. Điểm gọi M10 sau Verify Clean là hạng mục tích hợp. |
| M08 | Lưu trữ và kiểm tra kết quả | HDFS, Hive, Python | Bản lưu kiểm chứng theo lượt chạy | Đối chiếu Hive/Pig theo manifest Clean hoặc Clean + Recovered và phục hồi công bố theo checksum. |

**Luồng thực thi**

```text
Traffic CSV → M02 Flume → M04 Raw Traffic ─┐
Sensors CSV → M03 Sqoop → M04 Raw Sensors ─┴→ M05 Clean

M05 Clean → M07 Verify Clean → _CLEAN_READY
├─ Nhánh dự báo khi tích hợp
│  └─ M10 Chuẩn bị cửa sổ → SparseGWN-STID → HDFS Forecast và _FORECAST_READY
└─ Oozie Decision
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

**Xử lý lỗi và nghiệm thu** — Lô báo lỗi khi dữ liệu Clean sai checksum, giờ đích có 0 cảm biến thuộc checkpoint ghi đủ hai số đo hoặc lưới giờ Madrid có mốc mơ hồ hay không tồn tại. Kiểm thử cục bộ đạt 4/4 ca với ORC và checkpoint thật, dùng HDFS và Hive mô phỏng. Ca đối chiếu cho kết quả khớp notebook trên toàn bộ 53.268 dòng. Nghiệm thu trên cụm gồm một lượt M07 gọi M10 sau Verify Clean, đọc lại phân vùng Hive, kiểm tra `_FORECAST_READY` và thử chạy lại sau lỗi công bố.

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
| Shell Action dự báo | Sau Verify Clean, khi tích hợp M10 | Truyền `_CLEAN_READY` và checkpoint cho M10 |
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
- [ ] **M07.14** Tích hợp Shell Action gọi M10 sau `verify-clean`. Truyền marker Clean vừa công bố, cấu hình checkpoint và ghi nhận `forecast_id` cùng đường dẫn `_FORECAST_READY`.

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

## 3. Dữ liệu bàn giao giữa các module

| Dữ liệu hoặc tín hiệu | Module ghi | Module đọc | Điều kiện bàn giao |
|---|---|---|---|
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
