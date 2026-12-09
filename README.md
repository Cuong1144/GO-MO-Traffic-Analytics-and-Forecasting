# Giám sát và phân tích giao thông từ dữ liệu cảm biến GO-MO

Dự án xử lý số đo giao thông Madrid trên Hadoop. Flume nạp lô Traffic vào HDFS, Sqoop nhập danh mục cảm biến từ MySQL, Hive làm sạch và ghép dữ liệu. Oozie điều phối các bước xác minh, phân tích bằng Hive/Pig trên Tez và công bố kết quả.

| Phần | Mô-đun |
| --- | --- |
| Hạ tầng, dữ liệu nguồn và vùng Raw | [M00](M00/README.md), [M01](M01/README.md), [M02](M02/README.md), [M03](M03/README.md), [M04](M04/README.md) |
| Làm sạch, điều phối và phân tích | [M05](M05/README.md), [M06](M06/README.md), [M07](M07/README.md), [M08](M08/README.md) |
| Khôi phục số đo lịch sử bằng Graph WaveNet | [M09](M09/README.md) |
| Dự báo lưu lượng và độ chiếm dụng bằng SparseGWN-STID | [M10](M10/README.md) |
| Dashboard đọc lô cảm biến theo phút và kết quả dự báo | [M11](M11/README.md) |

Xem [sơ đồ pipeline](mermaid-diagram2.png) và [phân rã kiến trúc](PHAN_RA_KIEN_TRUC_GO_MO.md). M10 đọc dữ liệu Clean sau khi có dấu `_CLEAN_READY` và công bố bản dự báo qua `_FORECAST_READY`. Hai nhánh M09 và M10 có mục đích và đầu ra riêng.

## Chuẩn bị dữ liệu và chạy

1. Tải `traffic_data_2022.csv`, `traffic_data_2023.csv`, `traffic_data_2024.csv` và `traffic_sensors.csv` từ [bộ dữ liệu GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO) vào thư mục `data/` ở gốc dự án. Notebook huấn luyện còn sử dụng `routes-graph.pkl`. Xem [M01](M01/README.md) để biết cấu trúc dữ liệu và cách tạo lại hồ sơ khả năng đo khi tệp Sensors có checksum khác.
2. Chuẩn bị cụm GO-MO trên Ubuntu hoặc WSL2 theo [M00](M00/README.md). Thay đường dẫn ví dụ `/mnt/d/ML/BTLBigdata` bằng đường dẫn đến bản clone của bạn.
3. Nạp dữ liệu theo [M02](M02/README.md) và [M03](M03/README.md), sau đó chạy workflow theo [M07](M07/README.md). Lệnh kiểm thử liên kết nằm trong [tests](tests/README.md).
4. Dùng [M10](M10/README.md) để chạy dự báo từ manifest Clean và [M11](M11/README.md) để mở dashboard. Checkpoint M10 và notebook huấn luyện nằm trong [`model_du_bao/`](model_du_bao/). Gói M09 đi kèm checkpoint, scaler và manifest tại [`M09/runtime/go-mo-model/`](M09/runtime/go-mo-model/).

Dữ liệu nguồn được dẫn về kho GO-MO theo giấy phép CC BY 4.0. Các nhật ký, tệp thực thi sinh trong lúc chạy, đầu ra cục bộ và tài liệu nộp bài nằm ngoài Git.
