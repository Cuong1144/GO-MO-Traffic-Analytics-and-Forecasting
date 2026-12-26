# M02 · Nhập Traffic qua Flume

[ingest_traffic.py](ingest_traffic.py) tách CSV theo giờ Madrid. [Flume](flume.properties) chuyển tệp hoàn chỉnh vào [Raw trên HDFS](../M04/README.md). Hive kiểm đủ số dòng trước khi M02 ghi `_READY` theo giờ UTC cho M07.

> G01 V2 lưu Raw để kiểm toán. G08 nhận W2 cho Batch. Quy trình Flume dưới đây thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M02/run.sh --csv data/traffic_data_2022.csv --start 2022-01-01T00 --end 2022-01-01T04 --delay 0.25
```

`--start` được tính vào phạm vi, `--end` là mốc loại trừ. Chọn tệp Traffic của năm cần nạp và khoảng giờ phù hợp. Có thể tăng `--timeout` cho khoảng lớn. Máy cần đủ chỗ cho các tệp tạm của khoảng được chọn. Lệnh đọc trọn tệp CSV năm vì tệp nguồn được nhóm theo cảm biến. Khi đầu vào đã được lọc đầy đủ cho khoảng chọn và bỏ tiêu đề, dùng `--extract`.

Lần chạy lại so sánh dữ liệu của mỗi phân vùng với đầu vào và bỏ qua phân vùng đã công bố trùng khớp. Phân vùng có nội dung khác làm chương trình dừng để tránh ghi đè. Với hai giờ thử nghiệm M04, chương trình chỉ thay thế sau khi dữ liệu trùng khớp qua chuẩn hóa CRLF thành LF. Bản M04 được giữ dưới tên ẩn `._m04-original.csv`.

Xem [mô phỏng 100 cảm biến](../tests/simulation-100-sensors.md) để thử lô phút.
