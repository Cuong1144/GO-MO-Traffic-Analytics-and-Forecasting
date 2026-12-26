# GO-MO · Phân tích và dự báo giao thông Madrid

[English](README.md) · [Kiến trúc V2](PHAN_RA_KIEN_TRUC_GO_MO.md) · [Vận hành](V2_CA_NHAN.md)

GO-MO cập nhật thống kê giao thông từng phút, dự báo lưu lượng và độ chiếm dụng trong ba giờ tới, rồi đối chiếu kết quả theo giờ trước khi công bố.

## Luồng xử lý V2

1. [M13](M13/README.md) phát số đo mô phỏng vào Kafka. Hai nhóm đọc độc lập lưu bản gốc vào HDFS và kiểm tra dữ liệu.
2. [Bộ xử lý luồng](lambda2/p8/e2e/stream.py) cập nhật thống kê phút W1 và gộp mỗi 15 phút thành một khung W2.
3. [M10](M10/README.md) dùng 12 khung W2 của 4.439 cảm biến để dự báo 12 mốc tiếp theo bằng SparseGWN-STID.
4. [Nhánh xử lý lô](lambda2/p8/e2e/batch.py) dùng cùng W2 để tính theo giờ bằng Hive SQL. [Dashboard](lambda2/p8/e2e/dashboard.py) giữ bản đã xác minh trong lúc xử lý lượt mới.

## Kết quả

| Phép đo | Kết quả |
| --- | --- |
| [Hiệu năng V2](benchmarks/README.md) | Trung vị **619,9 giây** cho 799.020 số đo mô phỏng mỗi lượt. Cả 15 lần đối chiếu giờ đều khớp, Kafka hết tồn đọng cuối mỗi lượt. |
| [Sai số M10](benchmarks/m10/README.md) | Trên dữ liệu tháng 3–4/2024, MAE lưu lượng là **45,15 xe/giờ**, độ chiếm dụng là **1,89 điểm phần trăm**. Phương pháp đối chứng tốt nhất cho từng chỉ số đạt 70,78 và 2,33. |

Hiệu năng tính trên 5 lượt hoàn tất với tải cố định, loại một lần chạy lỗi. Sai số dự báo được đo riêng trên dữ liệu lịch sử.

[Sơ đồ luồng V2](docs/images/architecture-v2.svg) · [Bản đồ mã nguồn](lambda2/README.md) · [Kiểm thử theo mô-đun](tests/README.md)

## Kiểm tra từ bản clone

Tại thư mục gốc, dùng Python 3.10+ để đối chiếu [CSV](benchmarks/runs.csv), báo cáo và biểu đồ. Bước này không cần WSL hay dữ liệu nguồn.

```powershell
python -B -m unittest discover -s tests/cleanlab -p test_benchmark_v2.py
```

Để mở dashboard, chạy `python gomo.py` trên máy có `GO-MO-R1-LAB` đã cài dịch vụ và mô hình. Git không chứa CSV nguồn, ổ WSL hay nhật ký cục bộ.

## Chuẩn bị dữ liệu và chạy V1 dự phòng

1. Tải `traffic_data_2022.csv`, `traffic_data_2023.csv`, `traffic_data_2024.csv` và `traffic_sensors.csv` từ [bộ dữ liệu GO-MO](https://huggingface.co/datasets/dmariaa70/GO-MO) vào thư mục `data/` ở gốc dự án. Notebook huấn luyện còn sử dụng `routes-graph.pkl`. Xem [M01](M01/README.md) để biết cấu trúc dữ liệu và cách tạo lại hồ sơ khả năng đo khi tệp Sensors có checksum khác.
2. Chuẩn bị cụm GO-MO trên Ubuntu hoặc WSL2 theo [M00](M00/README.md). Thay đường dẫn ví dụ `/mnt/d/ML/BTLBigdata` bằng đường dẫn đến bản clone của bạn.
3. Nạp dữ liệu theo [M02](M02/README.md) và [M03](M03/README.md), sau đó chạy workflow theo [M07](M07/README.md). Lệnh kiểm thử liên kết nằm trong [tests](tests/README.md).

4. Xem [sơ đồ V1 và các điểm bàn giao](PHAN_RA_KIEN_TRUC_GO_MO_V1.md). Dữ liệu GO-MO sử dụng giấy phép CC BY 4.0.
