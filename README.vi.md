# Giám sát và phân tích giao thông từ dữ liệu cảm biến GO-MO

[English](README.md) · [Benchmark hệ thống](benchmarks/README.md)

## Bản chính thức của dự án cá nhân · Lambda V2

GO-MO xử lý giao thông Madrid theo hai nhịp. Dashboard cập nhật thống kê từng phút. Mỗi 15 phút, cùng một tập dữ liệu được chuyển sang nhánh dự báo toàn mạng và nhánh Batch để đối chiếu theo giờ.

[![Kiến trúc Lambda V2 của GO-MO](pipeline-go-mo-lambda-2.png)](pipeline-go-mo-lambda-2.png)

[Sơ đồ HTML](pipeline-go-mo-lambda-2.html) · [Phân rã M00–M17](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Định tuyến 8 nhóm Kafka](PHAN_RA_KIEN_TRUC_GO_MO.md#consumer-groups) · [Hướng dẫn vận hành](V2_CA_NHAN.md)

**Nghiệm thu sau khởi động nguội · 24/12/2026.** Lượt `e2e4355` xử lý 799.020 bản ghi mô phỏng từ 4.439 cảm biến trong 180 phút dữ liệu tăng tốc. M17 theo dõi 24 vị trí Kafka, ghi 15 mẫu khi Batch đang chạy và xác nhận lag cuối bằng 0. M08 khớp cả 3 giờ. [Chi tiết phép đo và giới hạn](PHAN_RA_KIEN_TRUC_GO_MO.md#kafka-tests).

### Benchmark hệ thống

Trên 5 lượt mô phỏng cùng tải, **thời gian trung vị là 10 phút 20 giây cho 799.020 bản ghi**, tương đương 1.289 bản ghi/giây tính từ mốc đầu đến khi xác minh xong. API M11 có p95 từ 29,25 đến 31,43 ms trên máy thử. Cả 5 lượt đều kết thúc với lag Kafka bằng 0.

[Báo cáo và giới hạn phép đo](benchmarks/README.md) · [Biểu đồ thời gian](benchmarks/timings.svg) · [Số liệu CSV](benchmarks/runs.csv)

### Khởi động V2

Tại thư mục gốc trên máy Windows đã cài `GO-MO-R1-LAB`, chạy lệnh sau trong PowerShell. Ảnh đĩa WSL, dữ liệu và biên nhận cục bộ không đi kèm bản clone Git.

```powershell
python gomo.py
```

Mở [dashboard V2](http://127.0.0.1:28888/) để xem W1, Batch M07/M08 và M17. [Trang chi tiết M11](http://127.0.0.1:28888/details) hiển thị số đo và dự báo đã xác minh. Lệnh mặc định không phát thêm dữ liệu. V1 vẫn là bản dự phòng.

Mở tệp HTML bằng trình duyệt sau khi tải về. Trên GitHub, chọn ảnh để phóng to.

## Kiến trúc nền và tài liệu V1 dự phòng

[Nghiệm thu toàn hệ thống ngày 15/12/2026](tests/NGHIEM_THU_07.md) trên 799.020 khóa phút mô phỏng. Ba giờ M08 khớp M11 và cả 21 vị trí Kafka đã đọc hết dữ liệu.

Dự án xử lý số đo giao thông Madrid trên Hadoop. Flume nạp lô Traffic vào HDFS, Sqoop nhập danh mục cảm biến từ MySQL, Hive làm sạch và ghép dữ liệu. Oozie điều phối các bước xác minh, phân tích bằng Hive/Pig trên Tez và công bố kết quả.

| Phần | Mô-đun |
| --- | --- |
| Hạ tầng, dữ liệu nguồn và vùng Raw | [M00](M00/README.md), [M01](M01/README.md), [M02](M02/README.md), [M03](M03/README.md), [M04](M04/README.md) |
| Làm sạch, điều phối và phân tích | [M05](M05/README.md), [M06](M06/README.md), [M07](M07/README.md), [M08](M08/README.md) |
| Khôi phục số đo lịch sử bằng Graph WaveNet | [M09](M09/README.md) |
| Dự báo lưu lượng và độ chiếm dụng bằng SparseGWN-STID | [M10](M10/README.md) |
| Dashboard HDFS/Kafka, W1, dự báo và đối chiếu theo giờ với M08 | [M11](M11/README.md) |
| Kafka KRaft, chính sách lưu và bảy nhóm nhận dữ liệu | [M12](M12/README.md) |
| Phát số đo cảm biến, mô phỏng và phát lại CSV | [M13](M13/README.md) |
| Làm sạch, thống kê phút W1 và tổng hợp 15 phút W2 | [M14](M14/README.md) |
| Dự báo W3 toàn mạng và phát kết quả qua Kafka | [M15](M15/README.md) |
| Lưu nguồn Kafka, phục vụ và lưu dự báo | [M16](M16/README.md) |
| Giám sát Kafka, độ trễ, cảnh báo và phục hồi | [M17](M17/README.md) |

Xem [sơ đồ nền V1](mermaid-diagram2.png) và [phân rã V1](PHAN_RA_KIEN_TRUC_GO_MO_V1.md). Từ `v17-m10`, [M07](M07/README.md) tự gọi M10 sau khi công bố `_CLEAN_READY`, ghi nhận `forecast_id` và đường dẫn `_FORECAST_READY` rồi xét điều kiện chạy M09. Hai nhánh M09 và M10 có mục đích và đầu ra riêng.

[Sơ đồ V1 với Kafka và kiến trúc Lambda](pipeline-go-mo-lambda.png) · [Bản HTML](pipeline-go-mo-lambda.html)

Sơ đồ mô tả thiết kế mở rộng M12–M17. M12 đã có broker KRaft, bốn topic dữ liệu, DLQ và cấu hình G01–G07. [M13](M13/README.md) phát vào Raw và cho phép M11 xem trước mẫu đã gửi. M16 đã có G01, G06 và G07. M14 xử lý G02–G04. M15 chạy G05. M17 theo dõi cả bảy nhóm và gửi số liệu giám sát cho M11.

## Chuẩn bị dữ liệu và chạy V1 dự phòng

1. Tải `traffic_data_2022.csv`, `traffic_data_2023.csv`, `traffic_data_2024.csv` và `traffic_sensors.csv` từ [bộ dữ liệu GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO) vào thư mục `data/` ở gốc dự án. Notebook huấn luyện còn sử dụng `routes-graph.pkl`. Xem [M01](M01/README.md) để biết cấu trúc dữ liệu và cách tạo lại hồ sơ khả năng đo khi tệp Sensors có checksum khác.
2. Chuẩn bị cụm GO-MO trên Ubuntu hoặc WSL2 theo [M00](M00/README.md). Thay đường dẫn ví dụ `/mnt/d/ML/BTLBigdata` bằng đường dẫn đến bản clone của bạn.
3. Nạp dữ liệu theo [M02](M02/README.md) và [M03](M03/README.md), sau đó chạy workflow theo [M07](M07/README.md). Lệnh kiểm thử liên kết nằm trong [tests](tests/README.md).
4. Dùng [M10](M10/README.md) để chạy dự báo từ manifest Clean và [M11](M11/README.md) để mở dashboard. Checkpoint M10 và notebook huấn luyện nằm trong [`model_du_bao/`](model_du_bao/). Gói M09 đi kèm checkpoint, scaler và manifest tại [`M09/runtime/go-mo-model/`](M09/runtime/go-mo-model/).

Dữ liệu nguồn được dẫn về kho GO-MO theo giấy phép CC BY 4.0. Các nhật ký, tệp thực thi sinh trong lúc chạy, đầu ra cục bộ và tài liệu nộp bài nằm ngoài Git.
