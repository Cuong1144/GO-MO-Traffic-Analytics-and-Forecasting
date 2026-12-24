# M02 · Nhập Traffic qua Flume

> G01 V2 lưu Raw để kiểm toán. G08 nhận W2 cho Batch. Quy trình Flume dưới đây thuộc V1. [Xem phân rã V2](../PHAN_RA_KIEN_TRUC_GO_MO.md).

Python đọc CSV theo luồng và ghi từng giờ địa phương Madrid thành một tệp tạm. Các giờ được phát theo thứ tự thời gian. Mỗi tệp được đóng hoàn chỉnh rồi chuyển bằng rename vào SpoolDir. Tham số `--delay` đặt khoảng nghỉ tính bằng giây giữa hai lần phát tệp.

Flume 1.11.0 nhận tệp từ SpoolDir, lưu sự kiện qua File Channel rồi ghi vào đường dẫn HDFS ẩn theo tên lô. Python chờ tệp HDFS đóng, đối chiếu từng byte với tệp đã phát rồi công bố dưới `/gomo/raw/traffic/year=YYYY/month=MM/day=DD/hour=HH/traffic-flume.csv`. Bảng `gomo_raw.traffic` được cập nhật phân vùng và đối chiếu số dòng thực tế qua Hive. [Cấu hình agent](flume.properties) · [Tài liệu Flume](https://flume.apache.org/FlumeUserGuide).

Sau khi Hive xác nhận số dòng, M02 ghi dấu hoàn tất theo giờ UTC cho Coordinator. Dấu trỏ đến phân vùng Raw theo giờ Madrid. [Điều phối M07](../M07/README.md).

Lần chạy lại so sánh dữ liệu của mỗi phân vùng với đầu vào và bỏ qua phân vùng đã công bố trùng khớp. Phân vùng có nội dung khác làm chương trình dừng để tránh ghi đè. Với hai giờ thử nghiệm M04, chương trình chỉ thay thế sau khi dữ liệu trùng khớp qua chuẩn hóa CRLF thành LF. Bản M04 được giữ dưới tên ẩn `._m04-original.csv`.

## Chạy trên GO-MO

Từ PowerShell tại thư mục gốc dự án.

```powershell
wsl -d GO-MO -u gomo -- bash M02/run.sh --csv data/traffic_data_2022.csv --start 2022-01-01T00 --end 2022-01-01T04 --delay 0.25
```

`--start` được tính vào phạm vi, `--end` là mốc loại trừ. Chọn tệp Traffic của năm cần nạp và khoảng giờ phù hợp. Có thể tăng `--timeout` cho khoảng lớn. Máy cần đủ chỗ cho các tệp tạm của khoảng được chọn. Lệnh đọc trọn tệp CSV năm vì tệp nguồn được nhóm theo cảm biến. Khi đầu vào đã được lọc đầy đủ cho khoảng chọn và bỏ tiêu đề, dùng `--extract`.

Lần triển khai đã phát bốn giờ đầu ngày 01/01/2022. Mỗi phân vùng có 17.672 dòng, tổng cộng 70.688. Khi chạy lại từ CSV nguyên năm 2022 với cùng cửa sổ giờ, cả bốn lô đều được dùng lại và Hive vẫn đếm đúng 70.688 dòng. [Nhật ký lần đầu](runtime/replay.log) · [Nhật ký chạy lại](runtime/retry.log).

`M02/simulate.sh` ghi lô phút vào `/gomo/simulation/<run_id>/minute/`. Sau khi HDFS xác nhận tệp CSV đã ghi xong, trình phát công bố tệp JSON cùng tên dưới `minute-ready/`, kèm checksum, số dòng và danh sách cảm biến dự kiến. [Thống kê trực tiếp M11](../M11/README.md)
